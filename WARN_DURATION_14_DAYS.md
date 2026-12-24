# Warning duration change (24 December 2026)

New **local Telegram chat** warnings issued through the bot's warning RPC
last **14 days** instead of 7. Existing warnings with legacy
`expires_in_days=7` metadata (or without a duration) still expire in 7 days.

At startup `iris.py` applies only the updated `pear_issue_warning` function
from `schema.sql` and verifies it before enabling chat warning issuance.
If the database role cannot replace this function, all other bot commands
continue working but local warning issuance fails closed with a readable error.
Grant ownership / deploy the SQL function with appropriate privileges and restart.

The SQL ledger, user-facing warning displays, and automatic 3-warning threshold
now use the same mixed-duration rules. The external GDE.WTF `POST /warn`
request for `!варн` also sends `expires_in_days=14`, but its actual expiry
remains controlled by the external server. This cannot be guaranteed or verified
until the upstream backend explicitly honors that field.
