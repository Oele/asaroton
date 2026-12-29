//! The log, written by a thread of its own.
//!
//! Standard output is a socket of journald's on a server, and one that journald stops reading when
//! it has to wait for its own disk. That socket holds a few hundred lines. Without this queue
//! whoever logs one more waits as well: every request, and the calls of the SFU in this process
//! (tracker #543). So a line is put in memory here, and lines are dropped when that is full.
//!
//! Everything that is logged comes through here, and each entry leaves as one line: the control
//! characters in it are written out ([`one_line`]), so that whoever reads the log can go by its
//! lines.

use std::{
    borrow::Cow,
    fmt::Write as _,
    io::{self, Write},
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

/// What can wait to be written, in bytes: tens of thousands of lines.
const MOST_WAITING: usize = 8 * 1024 * 1024;
/// How long the end of the process waits for the last lines to be written.
const AT_THE_END: Duration = Duration::from_secs(2);

/// The colours that the subscriber gives an entry (dimmed, bold, italic, and one for each level).
const COLOURS: [&str; 9] = [
    "\x1b[0m", "\x1b[1m", "\x1b[2m", "\x1b[3m", "\x1b[31m", "\x1b[32m", "\x1b[33m", "\x1b[34m",
    "\x1b[35m",
];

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

/// The entry with its control characters written out as in JSON (`\n`, `\u001b`), so that this is
/// right for both formats of the log. The end of its line stays, and so do its colours.
fn one_line(entry: &str) -> Cow<'_, str> {
    let (mut rest, end) = match entry.strip_suffix('\n') {
        Some(text) => (text, "\n"),
        None => (entry, ""),
    };
    if !rest.contains(char::is_control) {
        return Cow::Borrowed(entry);
    }
    let mut line = String::with_capacity(entry.len() + 16);
    while let Some(at) = rest.find(char::is_control) {
        let (before, from) = rest.split_at(at);
        line.push_str(before);
        if let Some(colour) = COLOURS.iter().find(|colour| from.starts_with(**colour)) {
            let (colour, after) = from.split_at(colour.len());
            line.push_str(colour);
            rest = after;
            continue;
        }
        let mut from = from.chars();
        match from.next() {
            Some('\n') => line.push_str("\\n"),
            Some('\r') => line.push_str("\\r"),
            Some('\t') => line.push_str("\\t"),
            Some(other) => {
                let _ = write!(line, "\\u{:04x}", u32::from(other));
            }
            None => {}
        }
        rest = from.as_str();
    }
    line.push_str(rest);
    line.push_str(end);
    Cow::Owned(line)
}

/// Takes one entry with each write, as the subscriber gives them.
impl Write for &LogQueue {
    fn write(&mut self, entry: &[u8]) -> io::Result<usize> {
        let text = String::from_utf8_lossy(entry);
        let line = one_line(&text).into_owned();
        let mut waiting = self.waiting();
        if !waiting.started {
            drop(waiting);
            io::stdout().write_all(line.as_bytes())?;
        } else if waiting.text.len() + line.len() > self.most {
            waiting.dropped += 1;
        } else {
            waiting.text.extend_from_slice(line.as_bytes());
            self.news.notify_one();
        }
        Ok(entry.len())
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
    fn control_characters_are_written_out() {
        for (entry, line) in [
            ("room=!a:b.test\n", "room=!a:b.test\n"),
            ("no end", "no end"),
            ("", ""),
            ("\n", "\n"),
            ("room=!a\nb\n", "room=!a\\nb\n"),
            ("two at the end\n\n", "two at the end\\n\n"),
            (
                "a\r\tb\0c\u{7f}d\u{85}\n",
                "a\\r\\tb\\u0000c\\u007fd\\u0085\n",
            ),
            ("\x1b[33m WARN\x1b[0m é\n", "\x1b[33m WARN\x1b[0m é\n"),
            ("\x1b[8m\x1b]0;x\x07\n", "\\u001b[8m\\u001b]0;x\\u0007\n"),
        ] {
            assert_eq!(one_line(entry), line, "{entry:?}");
        }
    }

    /// What a subscriber with this queue writes of two entries, the first with an ID and a text
    /// that have more than one line.
    fn logged(json: bool) -> String {
        struct Kept(Sender<Vec<u8>>);
        impl Write for Kept {
            fn write(&mut self, text: &[u8]) -> io::Result<usize> {
                let _ = self.0.send(text.to_vec());
                Ok(text.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let queue: &'static LogQueue = Box::leak(Box::new(LogQueue::new(100_000)));
        let (written, texts) = channel();
        queue.start(Kept(written)).unwrap();
        let log = tracing_subscriber::fmt().with_writer(move || queue);
        let write = || {
            let room = "!a\nb\x1b[8m";
            tracing::warn!(%room, "one\nand two");
            tracing::info!("the next");
        };
        if json {
            tracing::subscriber::with_default(log.json().finish(), write);
        } else {
            tracing::subscriber::with_default(log.with_ansi(true).finish(), write);
        }
        queue.finish();
        String::from_utf8(texts.try_iter().flatten().collect()).unwrap()
    }

    #[test]
    fn an_entry_is_one_line() {
        let text = logged(false);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert!(lines[0].contains("\x1b[33m WARN\x1b[0m"), "{text}");
        assert!(lines[0].contains("one\\nand two"), "{text}");
        assert!(lines[0].ends_with("!a\\nb\\u001b[8m"), "{text}");
        assert!(lines[1].contains("the next"), "{text}");

        let text = logged(true);
        let entries: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(entries.len(), 2, "{text}");
        assert_eq!(entries[0]["fields"]["message"], "one\nand two");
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
