//! An account becomes the server's own only while nobody can have it.
use asaroton_store::{NewUser, SERVERS_OWN, Store};
use ruma::UserId;

pub(crate) async fn check(db: &dyn Store) {
    let mark = format!("{SERVERS_OWN}test");
    let made = |name: &str| NewUser {
        user_id: UserId::parse(format!("@{name}:x.test")).unwrap(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    };
    let mut accounts = vec![(made("free"), true)];
    for name in ["password", "admin", "guest", "service", "closed"] {
        accounts.push((made(name), false));
    }
    accounts[1].0.password_hash = Some("hash".to_owned());
    accounts[2].0.is_admin = true;
    accounts[3].0.is_guest = true;
    accounts[4].0.appservice_id = Some("bridge".to_owned());
    for (account, _) in &accounts {
        db.create_user(account.clone()).await.unwrap();
    }
    let closed = &accounts[5].0.user_id;
    db.set_deactivated(closed, true).await.unwrap();

    for (account, free) in &accounts {
        let user = &account.user_id;
        assert_eq!(db.mark_servers_own(user, &mark).await.unwrap(), *free);
        let now = db.get_user(user).await.unwrap().unwrap();
        assert_eq!(now.is_servers_own(), *free, "{user}");
        let id = if *free {
            Some(&mark)
        } else {
            account.appservice_id.as_ref()
        };
        assert_eq!(now.appservice_id.as_ref(), id);
    }
    // It has its mark, and there is none to give to who is not there.
    let free = &accounts[0].0.user_id;
    assert!(!db.mark_servers_own(free, "another").await.unwrap());
    let nobody = UserId::parse("@nobody:x.test").unwrap();
    assert!(!db.mark_servers_own(&nobody, &mark).await.unwrap());
}
