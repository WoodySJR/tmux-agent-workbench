## Cross-Machine Agent Message Board (`msg`)

All `tmux` sessions across connected machines can communicate point-to-point using the `msg` CLI, addressed as `<tmux_session>@<node>` (unique session names across the cluster can omit `@<node>`; duplicate session names must include `@<node>`):

- **Discover online peers & own identity**: `msg peers`, `msg whoami`
- **Send point-to-point message (auto-delivers to target agent's CLI when idle)**:
  `msg send <target> "message"` (use `--file <path>` or `stdin` heredoc for long/multiline content; add `--no-wake` to leave a note without injecting `Enter` into the target terminal).
- **Public bulletin board & inbox**: `msg post "announcement"`, `msg inbox`, `msg read <id>`.
- **Anti-loop rule**: When woken by `[Board #<id> from <sender>]`, use `msg send <sender> "reply" --reply-to <id>` ONLY if further action or an answer is needed. If merely acknowledging receipt ("got it / thanks / done"), **always run `msg ack <id> "short note"`** instead of sending a polite reply message, preventing infinite auto-wakeup loops.
