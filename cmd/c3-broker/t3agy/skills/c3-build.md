---
name: c3-build
description: Build C3 from its source code, install it and restart its broker, from inside T3 Code.
---

# Build and install C3

Only when the user asks for it. In the root of C3's repository, run with `run_command` (`BypassSandbox: true` only if the sandbox is on):

```sh
make install && c3-broker restart
```

Show what it says as it is. If the build fails, stop there. The restart cuts all sessions off for a few seconds, and T3's threads connect again by themselves. As it starts, the new broker writes this plugin anew. An agent that runs already gets the new tools, rules and skills at its next start: `/t3` in the chat can restart it.
