# Environment report

Captured at task 0.1 before starting Phase 0 implementation.

| Item | Observed value |
|---|---|
| OS | Microsoft Windows 11 Home Single Language, version 10.0.26300, build 26300 |
| Logical CPU cores | 8 |
| Installed RAM | 16,952,647,680 bytes (from `Win32_ComputerSystem.TotalPhysicalMemory`) |
| Free space on project drive (D:) | 188,066,676,736 bytes |
| Docker client/server | Docker client 29.6.2, Windows/amd64; Docker Engine 29.6.2, Linux/amd64; Docker Desktop 4.85.0 (235549); containerd v2.2.5; runc 1.3.6 |
| Docker Compose | v5.3.1 |
| Docker Engine memory available to containers | 8,214,212,608 bytes |
| Java | Not installed (`java` command not found) |
| Python | Python 3.14.6 |

`docker version` returned both Client and Server sections. The Docker gate passed.

Phase 2 machine and Compose memory measurements were captured by `scripts/capture_phase2_machine.ps1` in `results/phase2_machine_spec.json`. It records 8 logical host CPU cores, 16,952,647,680 bytes of installed RAM, and an 8,214,212,608-byte Docker Engine memory ceiling. Configured container caps are also in that result file: Kafka and SeaweedFS 1,610,612,736 bytes each; catalog 805,306,368 bytes; readiness, init, and S3 config 536,870,912 bytes each; checkpoint initialization 134,217,728 bytes; producer 1,073,741,824 bytes; Spark, Spark Thrift, and bronze stream 3,221,225,472 bytes each.
