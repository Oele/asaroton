//! An email address is the same one in whatever case, for every way onto an account. Two accounts
//! can have it from before that, each in another case: each keeps its own.
use asaroton_store::{
    AccountEmailStore, Error, NewUser, RegistrationEmail, ThreepidBinding, ThreepidConfirmation,
    ThreepidIssue, ThreepidPurpose, ThreepidSession, ThreepidStore, UserStore, now_ts,
};
use ruma::{UserId, user_id};

fn account(user: &UserId) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: Some("hash".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

fn confirmed(sid: &str, address: &str) -> ThreepidSession {
    let now = now_ts();
    ThreepidSession {
        purpose: ThreepidPurpose::Add,
        sid: sid.into(),
        client_secret: "client".into(),
        medium: "email".into(),
        address: address.into(),
        token_hash: "code".into(),
        send_attempt: 1,
        next_link: None,
        created_ts: now,
        last_sent_ts: now,
        expires_ts: now + 300_000,
        validated_at: None,
        failures: 0,
    }
}

/// `as_before` writes an address on an account without looking at the others.
pub(super) async fn check(
    db: &(impl UserStore + ThreepidStore + AccountEmailStore),
    as_before: impl AsyncFn(&UserId, &str),
) {
    let (ann, bob) = (user_id!("@ann:test"), user_id!("@bob:test"));
    for user in [ann, bob] {
        db.create_user(account(user)).await.unwrap();
    }
    let (now, expires) = (now_ts(), now_ts() + 300_000);
    let ask = |user, address, code| db.put_email_verification(user, address, code, expires);
    let confirm = |user, address, code| db.confirm_email_address(user, address, code, now);
    let found = async |address| {
        let found = db.email_in_any_case(address).await.unwrap();
        found
            .into_iter()
            .map(|(address, user)| (address, user.to_string()))
            .collect::<Vec<_>>()
    };
    let of = |address: &str, user: &UserId| (address.to_owned(), user.to_string());

    // Of two who confirm it at the same time one has it.
    assert!(ask(ann, "Box@example.org", "a").await.unwrap());
    assert!(ask(bob, "box@example.org", "b").await.unwrap());
    let (a, b) = tokio::join!(
        confirm(ann, "Box@example.org", "a"),
        confirm(bob, "box@example.org", "b")
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a != b, "{a} {b}");
    let (owner, stored, other) = if a {
        (ann, "Box@example.org", bob)
    } else {
        (bob, "box@example.org", ann)
    };
    assert_eq!(found("BOX@example.org").await, [of(stored, owner)]);

    // Nobody gets it on an account in another case, whichever way.
    for user in [owner, other] {
        assert!(!ask(user, "BOX@example.org", "c").await.unwrap());
    }
    let ThreepidIssue::Send(delivery) = db
        .put_threepid_session(confirmed("sid", "bOx@example.org"), 0)
        .await
        .unwrap()
    else {
        panic!("no session");
    };
    delivery.commit().await.unwrap();
    let done = db
        .confirm_threepid_session("sid", "client", "code", 5)
        .await
        .unwrap();
    assert_eq!(done, ThreepidConfirmation::Confirmed(None));
    let bound = db
        .bind_validated_threepid(other, "sid", "client")
        .await
        .unwrap();
    assert_eq!(bound, ThreepidBinding::InUse);
    let eve = user_id!("@eve:test");
    let address = Some(RegistrationEmail::VerifiedAddress("boX@example.org"));
    let refused = db
        .create_user_with_registration_evidence(account(eve), None, None, address)
        .await;
    assert!(
        matches!(refused, Err(Error::RegistrationEmailInUse)),
        "{refused:?}"
    );
    assert!(!db.user_exists(eve).await.unwrap());
    assert_eq!(found("box@example.org").await, [of(stored, owner)]);
    // Another address is another one.
    assert_eq!(found("box@example.com").await, []);
    assert_eq!(db.emails_on_several_accounts().await.unwrap(), 0);

    // Two from before: the one that is asked for comes first.
    as_before(other, "BOX@example.org").await;
    assert_eq!(db.emails_on_several_accounts().await.unwrap(), 1);
    let (first, second) = (of(stored, owner), of("BOX@example.org", other));
    assert_eq!(found(stored).await, [first.clone(), second.clone()]);
    assert_eq!(
        found("BOX@example.org").await,
        [second.clone(), first.clone()]
    );
    assert_eq!(found("bOX@example.org").await, [second, first]);
    // Two on one account are no such pair.
    as_before(ann, "Own@example.org").await;
    as_before(ann, "own@example.org").await;
    assert_eq!(db.emails_on_several_accounts().await.unwrap(), 1);
    // Each keeps the use of its own.
    assert!(
        db.put_email_reset("BOX@example.org", "reset", expires)
            .await
            .unwrap()
    );
    let whose = db.claim_email_reset("reset", now).await.unwrap();
    assert_eq!(whose.as_deref(), Some(other));

    db.remove_email_address(other, "BOX@example.org")
        .await
        .unwrap();
    assert_eq!(found("BOX@example.org").await, [of(stored, owner)]);
    assert!(!ask(other, "BOX@example.org", "d").await.unwrap());
    db.remove_email_address(owner, stored).await.unwrap();
    assert!(ask(other, "BOX@example.org", "e").await.unwrap());
}
