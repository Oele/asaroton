use std::{iter::once, pin::pin, task::Poll, time::Duration};

use futures::poll;
use ruma::owned_room_id;

use super::*;

#[tokio::test]
async fn duplicate_join_keeps_the_original_waiters_and_other_rooms_run() {
    let joins = RemoteJoins::default();
    let room = owned_room_id!("!joining:example.org");
    let other = owned_room_id!("!other:example.org");
    let joining = joins.begin(&room).unwrap();
    let mut first = pin!(joins.wait(once(&room)));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(joins.begin(&room).is_none());
    assert!(poll!(first.as_mut()).is_pending());
    let mut second = pin!(joins.wait(once(&room)));
    assert!(poll!(second.as_mut()).is_pending());
    assert!(matches!(
        poll!(pin!(joins.wait(once(&other)))),
        Poll::Ready(Ok(()))
    ));

    drop(joining);
    assert!(matches!(poll!(first), Poll::Ready(Ok(()))));
    assert!(matches!(poll!(second), Poll::Ready(Ok(()))));
}

#[tokio::test]
async fn a_transaction_waits_for_both_joins() {
    let joins = RemoteJoins::default();
    let rooms = [
        owned_room_id!("!a:example.org"),
        owned_room_id!("!b:example.org"),
    ];
    let a = joins.begin(&rooms[0]).unwrap();
    let b = joins.begin(&rooms[1]).unwrap();
    let mut wait = pin!(joins.wait(rooms.iter()));
    assert!(poll!(wait.as_mut()).is_pending());
    drop(a);
    assert!(poll!(wait.as_mut()).is_pending());
    drop(b);
    assert!(matches!(poll!(wait), Poll::Ready(Ok(()))));
}

#[tokio::test]
async fn cancelling_a_join_releases_waiters_even_if_the_room_is_joined_again() {
    let joins = RemoteJoins::default();
    let room = owned_room_id!("!joining:example.org");
    let mut attempt = Box::pin(async {
        let _joining = joins.begin(&room).unwrap();
        std::future::pending::<()>().await;
    });
    assert!(poll!(attempt.as_mut()).is_pending());
    let mut wait = pin!(joins.wait(once(&room)));
    assert!(poll!(wait.as_mut()).is_pending());
    drop(attempt);

    let _next = joins.begin(&room).unwrap();
    assert!(matches!(poll!(wait), Poll::Ready(Ok(()))));
    assert!(poll!(pin!(joins.wait(once(&room)))).is_pending());
}

fn assert_retryable(result: crate::Result<()>) {
    assert!(matches!(
        result.unwrap_err(),
        crate::Error::Service(asaroton_service::Error::Matrix {
            status: http::StatusCode::SERVICE_UNAVAILABLE,
            ..
        })
    ));
}

#[tokio::test]
async fn timeout_and_overload_are_retryable_and_cancelled_waits_free_capacity() {
    let joins = RemoteJoins::default();
    let room = owned_room_id!("!joining:example.org");
    let other = owned_room_id!("!other:example.org");
    let _joining = joins.begin(&room).unwrap();
    assert_retryable(joins.wait_with_timeout(once(&room), Duration::ZERO).await);

    let mut waiting = Vec::new();
    for _ in 0..MAX_WAITING {
        let mut wait = Box::pin(joins.wait(once(&room)));
        assert!(poll!(wait.as_mut()).is_pending());
        waiting.push(wait);
    }
    let Poll::Ready(full) = poll!(pin!(joins.wait(once(&room)))) else {
        panic!("an overloaded transaction must not queue");
    };
    assert_retryable(full);
    assert!(matches!(
        poll!(pin!(joins.wait(once(&other)))),
        Poll::Ready(Ok(()))
    ));
    drop(waiting.pop().unwrap());
    assert!(poll!(pin!(joins.wait(once(&room)))).is_pending());
}

#[tokio::test]
async fn a_second_join_waits_for_the_first_to_end() {
    let joins = RemoteJoins::default();
    let room = owned_room_id!("!joining:example.org");
    assert!(poll!(pin!(joins.ended(&room))).is_ready());
    let first = joins.begin(&room).unwrap();
    let mut second = pin!(joins.ended(&room));
    assert!(poll!(second.as_mut()).is_pending());
    drop(first);
    assert!(poll!(second).is_ready());
    assert!(joins.begin(&room).is_some());
}
