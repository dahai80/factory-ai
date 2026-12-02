# FactoryAI Requirements Policy

M0 control plane requirements and constraints.

- Configuration loads fail closed: any parse or validation error aborts startup.
- Stage S1 (quote) is blocked by two human gates: G1 (quote approval) and G1b (award).
- Stage roles must resolve to workers declared in team.yaml.
