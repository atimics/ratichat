# Audit lead approvals

ratiaudit files each proven smart contract lead as a GitHub issue in
`cenetex/ratiaudit` with the labels `ratiaudit-lead` and `lead:pending`. A
person must approve each lead before ratiaudit contacts the contract's owners.

RatiChat relays those leads to you. It posts each pending lead as a card in a
private Discord channel and/or a private Matrix room. You react to the card:

- ✅ approves the lead. RatiChat removes `lead:pending`, adds `lead:approved`,
  and comments `Approved by <name> via Discord|Matrix at <UTC time>`. A
  workflow in ratiaudit then acts on `lead:approved`.
- ❌ skips the lead. RatiChat removes `lead:pending`, adds `lead:skipped`,
  comments, and closes the issue.

The card is then edited to show the decision.

## Rules

- **The AI is not in the approval path.** The relay is plain code. Cards and
  reactions never go through the AI engine or its tools. The AI does not read
  the card channel or room, and it cannot approve. The bot's own reactions
  never count.
- **Only allowlisted people count.** A reaction counts only when it comes from
  an ID in `RATIAUDIT_APPROVER_DISCORD_IDS` or `RATIAUDIT_APPROVER_MATRIX_IDS`,
  on a card the relay posted.
- **First decision wins.** Before writing, the relay reads the issue again. If
  it is no longer `lead:pending` (for example, someone decided in the other
  chat or on GitHub), the relay changes nothing and shows the existing state
  on the card.
- **Private places only.** Cards describe unpatched bugs in live contracts. At
  start, and before each posting round, the relay refuses a Discord channel
  that `@everyone` can view and a Matrix room whose join rule is not `invite`.
  It logs a clear error and stays off for that place.
- The card channel must not be an AI chat channel: do not list it in
  `DISCORD_ALLOWED_CHANNEL_IDS`, `MATRIX_ROOM_ID`, or `PUBLIC_MATRIX_ROOM_IDS`.

## Settings

All settings are optional. The relay stays off unless the token, at least one
card channel, and that channel's approver IDs are set.

| Setting | Meaning |
| --- | --- |
| `RATIAUDIT_REPO` | Repo with the lead issues. Default `cenetex/ratiaudit`. |
| `RATIAUDIT_GITHUB_TOKEN` | Fine-grained GitHub token with **Issues: read and write** on that repo only. Secret. |
| `RATIAUDIT_POLL_SECONDS` | How often to look for new leads. Default `300` (minimum 30). |
| `RATIAUDIT_DISCORD_CHANNEL_ID` | Private Discord text channel for cards. |
| `RATIAUDIT_APPROVER_DISCORD_IDS` | Discord user IDs that may decide, separated by commas. |
| `RATIAUDIT_MATRIX_ROOM_ID` | Private Matrix room ID for cards (`!room:server`, not an alias). |
| `RATIAUDIT_APPROVER_MATRIX_IDS` | Matrix user IDs that may decide, separated by commas. |

## Set up

1. Create a fine-grained GitHub token. Limit it to `cenetex/ratiaudit` and give
   it **Issues: read and write** only.
2. Discord (optional): the bot must already be connected (see
   [Discord setup](DISCORD_SETUP.md)). Make a new text channel. Turn off
   **View Channel** for `@everyone`, and allow the bot and the approvers. The
   bot needs **View Channel**, **Send Messages**, **Add Reactions**, and
   **Read Message History** there. Copy the channel ID and the approvers' user
   IDs. The relay turns on Discord's reactions intent; it is not a privileged
   intent.
3. Matrix (optional): the bot must already be connected. Make an invite-only
   room, invite the bot, and let it join. Copy the room ID and the approvers'
   Matrix IDs. In an encrypted room the bot uses its existing encryption store.
4. Set the values. On Fly, put the token in a secret and the rest in secrets or
   `[env]`:

   ```sh
   fly secrets set --app ratichat-bot-prod RATIAUDIT_GITHUB_TOKEN=... \
     RATIAUDIT_DISCORD_CHANNEL_ID=... RATIAUDIT_APPROVER_DISCORD_IDS=...
   ```

5. Deploy, then check the logs for `Audit approval relay is on for ...`. If you
   see `Audit approval relay refuses ...`, fix the channel or room privacy and
   restart.

The card-to-issue mapping is saved in the bot database (`CHATBOT_DB_PATH`), so a
restart does not post the same lead twice.
