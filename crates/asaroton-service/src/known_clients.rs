//! From which addresses the accounts signed in last. Wrong passwords are counted apart there, so
//! that those from elsewhere do not keep the owner out. Kept in memory only.

use std::collections::{HashMap, VecDeque};

/// The addresses of an account at most, and the accounts.
const PER_ACCOUNT: usize = 8;
const ACCOUNTS: usize = 20_000;

#[derive(Debug, Default)]
pub(crate) struct KnownClients(parking_lot::Mutex<HashMap<String, VecDeque<String>>>);

impl KnownClients {
    pub(crate) fn is_known(&self, user: &str, client: &str) -> bool {
        let accounts = self.0.lock();
        (accounts.get(user)).is_some_and(|clients| clients.iter().any(|c| c == client))
    }

    /// `user` signed in from `client`.
    pub(crate) fn add(&self, user: &str, client: &str) {
        let mut accounts = self.0.lock();
        if accounts.len() >= ACCOUNTS
            && !accounts.contains_key(user)
            && let Some(any) = accounts.keys().next().cloned()
        {
            accounts.remove(&any);
        }
        let clients = accounts.entry(user.to_owned()).or_default();
        clients.retain(|c| c != client);
        if clients.len() == PER_ACCOUNT {
            clients.pop_front();
        }
        clients.push_back(client.to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_addresses_of_each_account_are_known() {
        let known = KnownClients::default();
        known.add("alice", "a0");
        assert!(known.is_known("alice", "a0"));
        assert!(!known.is_known("alice", "a1") && !known.is_known("bob", "a0"));
        for n in 1..PER_ACCOUNT {
            known.add("alice", &format!("a{n}"));
        }
        known.add("alice", "a0");
        known.add("alice", "b");
        assert!(known.is_known("alice", "a0"), "seen again since");
        assert!(!known.is_known("alice", "a1"));
        for n in 0..ACCOUNTS {
            known.add(&format!("user{n}"), "a0");
        }
        assert_eq!(known.0.lock().len(), ACCOUNTS);
    }
}
