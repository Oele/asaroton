INSERT INTO events
    (stream_ordering,event_id,room_id,event_type,state_key,sender,origin_server_ts,depth,json,received_ts) VALUES
    (7,'$old','!alpha:x','m.room.message',NULL,'@a:x',0,4,'{}',0),
    (8,'$tip','!alpha:x','m.room.message',NULL,'@a:x',0,5,'{}',0),
    (9,'$keep','!alpha:x','m.room.message',NULL,'@a:x',0,6,'{}',0);
INSERT INTO state_groups (id,room_id,prev_group) VALUES (10,'!alpha:x',NULL),(20,'!beta:x',NULL),(11,'!alpha:x',10);
INSERT INTO state_groups_state (state_group,event_type,state_key,event_id) VALUES
    (10,'m.room.name','','$n'),(11,'m.room.topic','','$p'),(20,'m.room.name','','$mock-beta-name');
INSERT INTO event_edges VALUES ('$old','$a'),('$m','$different'),('$tip','$old');
INSERT INTO event_auth VALUES ('$old','$n'),('$m','$different');
INSERT INTO forward_extremities VALUES ('!alpha:x','$tip'),('!beta:x','$m');
INSERT INTO missing_events VALUES ('!alpha:x','$unavailable','$old'),('!beta:x','$unavailable','$m');
INSERT INTO room_memberships (room_id,user_id,membership,event_id,sender,stream_ordering)
    VALUES ('!alpha:x','@a:x','join','$n','@a:x',1),('!beta:x','@a:x','join','$m','@a:x',4);
INSERT INTO room_aliases VALUES ('#alpha:x','!alpha:x','@a:x',1),('#beta:x','!beta:x','@a:x',2);
INSERT INTO event_txn_ids VALUES
    ('@a:x','dev','send:alpha','$old',0),('@a:x','dev','event:$old','client-alpha',0),
    ('@a:x','dev','send:beta','$m',0),('@a:x','dev','event:$m','$old',0);
INSERT INTO receipts (room_id,user_id,receipt_type,thread_id,event_id,data,stream_id) VALUES
    ('!alpha:x','@a:x','m.read','','$old','{}',1),('!alpha:x','@b:x','m.read','$old','$keep','{}',2),
    ('!alpha:x','@c:x','m.read','','$tip','{}',3),('!beta:x','@a:x','m.read','','$m','{}',4);
INSERT INTO thread_subscriptions
    (user_id,room_id,thread_root,subscribed,automatic,stream_id) VALUES
    ('@a:x','!alpha:x','$old',TRUE,FALSE,1),('@a:x','!alpha:x','$tip',TRUE,FALSE,2),('@a:x','!beta:x','$m',TRUE,FALSE,3);
INSERT INTO account_data VALUES
    ('@a:x','!alpha:x','t','{}',1),('@a:x','!beta:x','t','{}',2),('@a:x','','t','{}',3);
INSERT INTO invite_state (room_id,user_id,state) VALUES ('!alpha:x','@b:x','[]'),('!beta:x','@b:x','[]');
INSERT INTO sticky_events (event_id,room_id,sender,stream_ordering,expires_at) VALUES
    ('$old','!alpha:x','@a:x',7,99),('$tip','!alpha:x','@a:x',8,99),('$m','!beta:x','@a:x',4,99);
INSERT INTO soft_failed_sticky (event_id,room_id,expires_at) VALUES
    ('$old','!alpha:x',99),('$tip','!alpha:x',99),('$m','!beta:x',99);
INSERT INTO event_delay_ids (event_id,user_id,delay_id) VALUES
    ('$old','@a:x','one'),('$tip','@a:x','two'),('$m','@a:x','three');
