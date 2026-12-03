# Confluent Streamhouse AI Hackathon

- [Workshop](quickstart-streamhouse/) contains Confluent’s official quickstart, pinned as a Git submodule. Follow the [F1 walkthrough](quickstart-streamhouse/docs/agentic-pit-decisions/walkthrough.md) here.
- [Hackathon](hackathon/) is the workspace for the original project.

## Run the Workshop Locally

From the repository root in PowerShell, enter the workshop and preview the Pit Wall with simulated data:

```powershell
. .\enter-workshop.ps1
uv run --locked f1-pitwall --mock
```

On a fresh clone, run `git submodule update --init` first and install the Windows tools listed in the F1 walkthrough. The launcher uses the project-local tools when available and otherwise uses those on your path.

The live walkthrough provisions resources in Confluent Cloud. Its deployment step generates the credential card used by the race simulator and the live dashboard.
