-- To-device messages for devices that do not exist were kept forever (tracker #138): a message
-- is deleted only when its device syncs past it. They are no longer stored, and a device's
-- messages now go with the device; these are the ones already kept.
DELETE FROM to_device_messages m
 WHERE NOT EXISTS (SELECT 1 FROM devices d WHERE d.user_id = m.user_id AND d.device_id = m.device_id);
