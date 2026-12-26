//! The log, written by a thread of its own.
//!
//! Standard output is a socket of journald's on a server, and one that journald stops reading when
//! it has to wait for its own disk. That socket holds a few hundred lines. Without this queue
//! whoever logs one more waits as well: every request, and the calls of the SFU in this process
//! (tracker #543). So a line is put in memory here, and lines are dropped when that is full.

use std::{
    io::{self, Write},
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

/// What can wait to be written, in bytes: tens of thousands of lines.
const MOST_WAITING: usize = 8 * 1024 * 1024;
/// How long the end of the process waits for the last lines to be written.
const AT_THE_END: Duration = Duration::from_secs(2);

/// The queue of this process.
pub static LOG: LogQueue = LogQueue::new(MOST_WAITING);

#[derive(Debug)]
pub struct LogQueue {
    most: usize,
    waiting: Mutex<Waiting>,
    /// There is something to write.
    news: Condvar,
    /// Everything is written.
    written: Condvar,
}

#[derive(Debug)]
struct Waiting {
    text: Vec<u8>,
    /// Lines for which there was no room.
    dropped: u64,
    /// The thread is writing what it took out of `text`.
    writing: bool,
    /// There is a thread that writes. Until then whoever logs does.
    started: bool,
}

impl LogQueue {
    const fn new(most: usize) -> Self {
        Self {
            most,
            waiting: Mutex::new(Waiting {
                text: Vec::new(),
                dropped: 0,
                writing: false,
                started: false,
            }),
            news: Condvar::new(),
            written: Condvar::new(),
        }
    }

    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Have a thread write to `out` from now on.
    pub fn start(&'static self, out: impl Write + Send + 'static) -> io::Result<()> {
        self.waiting().started = true;
        let thread = std::thread::Builder::new().name("log".into());
        if let Err(e) = thread.spawn(move || self.write_to(out)) {
            self.waiting().started = false;
            return Err(e);
        }
        Ok(())
    }

    fn write_to(&self, mut out: impl Write) {
        let mut text = Vec::new();
        loop {
            let dropped = {
                let mut waiting = self.waiting();
                waiting.writing = false;
                if waiting.text.is_empty() {
                    self.written.notify_all();
                }
                let mut waiting = self
                    .news
                    .wait_while(waiting, |w| w.text.is_empty())
                    .unwrap_or_else(PoisonError::into_inner);
                std::mem::swap(&mut waiting.text, &mut text);
                waiting.writing = true;
                std::mem::take(&mut waiting.dropped)
            };
            // There is nobody to tell when this fails.
            let _ = out.write_all(&text).and_then(|()| out.flush());
            text.clear();
            text.shrink_to(64 * 1024);
            if dropped > 0 {
                tracing::warn!(
                    lines = dropped,
                    "the log could not be written for a while, and lines are missing before this one"
                );
            }
        }
    }

    /// Wait until everything is written, for a while at most.
    pub fn finish(&self) {
        let _ = self
            .written
            .wait_timeout_while(self.waiting(), AT_THE_END, |w| {
                w.started && (w.writing || !w.text.is_empty())
            });
    }
}

/// Takes one line with each write, as the subscriber gives them.
impl Write for &LogQueue {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        let mut waiting = self.waiting();
        if !waiting.started {
            drop(waiting);
            return io::stdout().write(line);
        }
        if waiting.text.len() + line.len() > self.most {
            waiting.dropped += 1;
        } else {
            waiting.text.extend_from_slice(line);
            self.news.notify_one();
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{Receiver, Sender, channel};

    use super::*;

    /// Like a socket that nobody reads: each write waits for a word.
    struct Slow {
        go: Receiver<()>,
        written: Sender<Vec<u8>>,
    }

    impl Write for Slow {
        fn write(&mut self, text: &[u8]) -> io::Result<usize> {
            let _ = self.go.recv();
            let _ = self.written.send(text.to_vec());
            Ok(text.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn whoever_logs_does_not_wait_for_what_reads_the_log() {
        let queue: &'static LogQueue = Box::leak(Box::new(LogQueue::new(100)));
        let ((go, wait), (written, lines)) = (channel(), channel());
        queue.start(Slow { go: wait, written }).unwrap();
        let log = |text: &str| (&*queue).write_all(text.as_bytes()).unwrap();
        log("first\n");
        // The thread has taken the first line out, and waits.
        while !queue.waiting().writing {
            std::thread::yield_now();
        }
        for _ in 0..30 {
            log("123456789\n");
        }
        let (full, dropped) = {
            let waiting = queue.waiting();
            (waiting.text.len(), waiting.dropped)
        };
        assert_eq!((full, dropped), (100, 20));

        go.send(()).unwrap();
        go.send(()).unwrap();
        assert_eq!(lines.recv().unwrap(), b"first\n");
        assert_eq!(lines.recv().unwrap(), "123456789\n".repeat(10).as_bytes());
        queue.finish();
        let waiting = queue.waiting();
        assert!(!waiting.writing && waiting.text.is_empty() && waiting.dropped == 0);
    }

    #[test]
    fn the_end_does_not_wait_for_ever() {
        let queue: &'static LogQueue = Box::leak(Box::new(LogQueue::new(100)));
        // Nothing to wait for: no thread, or nothing logged.
        queue.finish();
        let ((_go, wait), (written, _lines)) = (channel(), channel());
        queue.start(Slow { go: wait, written }).unwrap();
        queue.finish();
        (&*queue).write_all(b"never read\n").unwrap();
        let begin = std::time::Instant::now();
        queue.finish();
        assert!(begin.elapsed() >= AT_THE_END && begin.elapsed() < 3 * AT_THE_END);
    }
}
