# Security policy

## Supported versions

quorumfs is pre-release. Security fixes go to `main` only, until 0.1.0 is published.

## Reporting a vulnerability

Please **don't** open a public issue. Report it privately through GitHub instead: go to
the repository's **Security** tab and choose **Report a vulnerability**. Include what an
attacker can do, the affected versions or commits, and steps to reproduce if you have them.

You'll get an acknowledgement within a week. Once a fix is ready, we'll publish an
advisory and credit you, unless you'd rather stay anonymous.

## Scope

quorumfs assumes trusted nodes (see "Assumptions" and "Security" in `DESIGN.md`). These
are in scope:

- getting into a cluster without the gossip key or a certificate from the cluster's CA;
- breaking the guarantees `DESIGN.md` gives (for example two leases holding one fencing
  token, or an acknowledged write lost while a majority of its replicas is alive);
- crashing or hanging a node with malformed network input.

A malicious node that already holds valid cluster credentials is out of scope.
