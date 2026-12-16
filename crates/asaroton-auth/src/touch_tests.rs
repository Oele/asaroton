use std::{
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use ruma::{device_id, user_id};

use super::{DeviceTouches, TOUCH_INTERVAL, reserve_touch};

#[test]
fn concurrent_requests_reserve_one_write_per_interval() {
    const WORKERS: usize = 6;
    let touches = DeviceTouches::new();
    let start = Instant::now();
    let barrier = Barrier::new(WORKERS);
    for round in 0..8 {
        let now = start + TOUCH_INTERVAL * round;
        let winners = thread::scope(|scope| {
            let workers: Vec<_> = (0..WORKERS)
                .map(|_| {
                    scope.spawn(|| {
                        let key = (
                            user_id!("@alice:test").to_owned(),
                            device_id!("A").to_owned(),
                        );
                        barrier.wait();
                        reserve_touch(&touches, key, now)
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| usize::from(worker.join().unwrap()))
                .sum::<usize>()
        });
        assert_eq!(winners, 1, "round {round}");
    }
}

#[test]
fn skipped_requests_neither_extend_nor_rewind_the_minute() {
    let touches = DeviceTouches::new();
    let key = (
        user_id!("@alice:test").to_owned(),
        device_id!("A").to_owned(),
    );
    let reserve = |at| reserve_touch(&touches, key.clone(), at);
    let start = Instant::now();
    let next = start + Duration::from_secs(60);
    assert!(reserve(start));
    assert!(!reserve(next.checked_sub(Duration::from_nanos(1)).unwrap()));
    assert!(reserve(next));
    assert!(!reserve(start));
    assert!(!reserve(next));
}

#[test]
fn reservations_are_independent_per_user_and_device() {
    let touches = DeviceTouches::new();
    let now = Instant::now();
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    let a = device_id!("A");
    let b = device_id!("B");
    for (user, device) in [(alice, a), (alice, b), (bob, a)] {
        let key = (user.to_owned(), device.to_owned());
        assert!(reserve_touch(&touches, key.clone(), now));
        assert!(!reserve_touch(&touches, key, now));
    }
}
