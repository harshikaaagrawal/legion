-- Only replies that explicitly report a terminal outcome write these columns. Older servers
-- leave both null and do not overwrite a recorded outcome when settling an attempt.
alter table message_deliveries
  add column command_outcome text,
  add column command_outcome_at timestamptz;

-- The new columns start null on every existing row. Enforce the pair on writes without
-- scanning the table while the migration holds its lock.
alter table message_deliveries add constraint message_deliveries_command_outcome_check
  check ((command_outcome is null and command_outcome_at is null) or
         (command_outcome is not null and command_outcome in ('ran', 'refused', 'not_sent') and
          command_outcome_at is not null and accepted_at is not null)) not valid;
