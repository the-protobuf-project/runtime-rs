# Vector status

Written by `cargo test -p tpp-link --test vectors` when LINK_VEC_REPORT is set; overwritten at each run.

```
file                          cases passed failed skipped  skipped because
bad_input.linkvec               283    283      0       0  
calls.linkvec                   133    133      0       0  
crc_binding.linkvec              39     39      0       0  
examples.linkvec                 41     41      0       0  
fragments.linkvec                71     71      0       0  
frame.linkvec                    47     47      0       0  
handshake.linkvec                96     96      0       0  
reliability.linkvec             110    110      0       0  
scheduler.linkvec                20     20      0       0  
security.linkvec                196      9      0     187  187 needs security
security_streaming.linkvec        2      0      0       2  2 needs security
sequence.linkvec                 49     49      0       0  
session.linkvec                 125    125      0       0  
setup.linkvec                    53     53      0       0  
stream.linkvec                   41     41      0       0  
streaming.linkvec               359    359      0       0  
total                          1665   1476      0     189  189 needs security
```

Cases of the shared files that the runner helps (tests/vectors/run.rs; to fix in the link repository):

- `security.linkvec/off_a_peer_required`: the case ends in a SETUP_TIMEOUT restart, which asks the nonce source, but has no nonce line (vectors.md: asking an empty queue fails the case); the runner queues 5566AA01, the value of the other setup_timeout cases
- `security.linkvec/off_b_peer_required`: the case ends in a SETUP_TIMEOUT restart, which asks the nonce source, but has no nonce line (vectors.md: asking an empty queue fails the case); the runner queues 5566AA01, the value of the other setup_timeout cases
