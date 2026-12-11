# Changelog

All notable changes to this project will be documented in this file.

## [0.13.3] - 2026-12-11
### Details
#### Changed
- Bump rustls dev-dependency to 0.23.48 and switch test crypto provider from ring to aws-lc-rs by @alex-karpenko in [#39](https://github.com/alex-karpenko/kube-lease-manager/pull/39)

## [0.13.2] - 2026-11-27
### Details
#### Changed
- Bump MSRV to 1.95 to update vulnerable dependencies by @alex-karpenko in [#38](https://github.com/alex-karpenko/kube-lease-manager/pull/38)

## [0.13.1] - 2026-11-02
### Details
#### Fixed
- Update k3s test images to latest tags, default Kube version to v1.37 by @alex-karpenko in [#37](https://github.com/alex-karpenko/kube-lease-manager/pull/37)

## [0.13.0] - 2026-11-02
### Details
#### Breaking changes
- Update kube/v5.0, k8s-openapi/v0.29 dependencies, MSRV/1.89, MK8SV/v1.33 by @alex-karpenko in [#36](https://github.com/alex-karpenko/kube-lease-manager/pull/36)

#### Changed

## [0.12.0] - 2026-06-16
### Details
#### Breaking changes
- Update kube/v4.0, k8s-openapi/v0.28, rand/0.10 dependencies, MK8SV/v1.32 by @alex-karpenko in [#35](https://github.com/alex-karpenko/kube-lease-manager/pull/35)

#### Changed
- Replace external Kubernetes dependency with testcontainers-managed k3s cluster for tests by @alex-karpenko in [#34](https://github.com/alex-karpenko/kube-lease-manager/pull/34)

## [0.11.1] - 2026-01-23
### Details
#### Fixed
- Handle inconsistent and empty lease specifications by @nicolas-vivot in [#31](https://github.com/alex-karpenko/kube-lease-manager/pull/31)

## New Contributors
* @nicolas-vivot made their first contribution in [#31](https://github.com/alex-karpenko/kube-lease-manager/pull/31)

## [0.11.0] - 2026-01-17
### Details
#### Breaking changes
- Update kube/v3.0, k8s-openapi/v0.27 dependencies, MSRV/v1.88, MK8SV/v1.31 by @alex-karpenko in [#29](https://github.com/alex-karpenko/kube-lease-manager/pull/29)

#### Changed

## [0.10.0] - 2025-09-11
### Details
#### Breaking changes
- Update dependencies - kube v2.0.0 and k8s-openapi v0.26.0, MSRV 1.85 by @alex-karpenko in [#28](https://github.com/alex-karpenko/kube-lease-manager/pull/28)

#### Changed

## [0.9.0] - 2025-05-14
### Details
#### Breaking changes
- Update kube=1.0, k8s-openapi=0.25, MSRV=1.82 and MK8SV=1.30 by @alex-karpenko in [#27](https://github.com/alex-karpenko/kube-lease-manager/pull/27)

#### Changed

#### Fixed
- Fix grammar in readme and documentation comments by @alex-karpenko in [#26](https://github.com/alex-karpenko/kube-lease-manager/pull/26)

## [0.8.0] - 2025-03-14
### Details
#### Breaking changes
- Update kube v0.99, rand v0.9 by @alex-karpenko in [#25](https://github.com/alex-karpenko/kube-lease-manager/pull/25)

#### Changed

## [0.7.0] - 2024-12-24
### Details
#### Breaking changes
- Update kube v0.98, k8s-openapi v0.24, MSRV v1.81, MK8SV v1.28 by @alex-karpenko in [#18](https://github.com/alex-karpenko/kube-lease-manager/pull/18)

#### Changed

## [0.6.0] - 2024-11-22
### Details
#### Breaking changes
- Update dependencies by @alex-karpenko in [#17](https://github.com/alex-karpenko/kube-lease-manager/pull/17)

#### Changed

## [0.5.0] - 2024-10-12
### Details
#### Breaking changes
- Update kube to v0.96 by @alex-karpenko in [#15](https://github.com/alex-karpenko/kube-lease-manager/pull/15)

#### Changed

## [0.4.0] - 2024-09-18
### Details
#### Breaking changes
- Update kube to v0.95, k8s-openapi to v0.23 by @alex-karpenko in [#14](https://github.com/alex-karpenko/kube-lease-manager/pull/14)

#### Changed

## [0.3.0] - 2024-09-14
### Details
#### Breaking changes
- Update kube dependency to v0.94 by @alex-karpenko in [#13](https://github.com/alex-karpenko/kube-lease-manager/pull/13)

#### Changed
- Improve tests quality by @alex-karpenko in [#12](https://github.com/alex-karpenko/kube-lease-manager/pull/12)

## [0.2.0] - 2024-07-24
### Details
#### Changed
- Update dependencies by @alex-karpenko in [#10](https://github.com/alex-karpenko/kube-lease-manager/pull/10)

## [0.1.6] - 2024-07-24
### Details
#### Fixed
- Fix non-inclusive ranges of random generators by @alex-karpenko in [#9](https://github.com/alex-karpenko/kube-lease-manager/pull/9)
- Fix concurrent Lease resource creating by @alex-karpenko in [#11](https://github.com/alex-karpenko/kube-lease-manager/pull/11)

## [0.1.5] - 2024-07-13
### Details
#### Added
- Add example of watch approach - simple jobs logger by @alex-karpenko in [#8](https://github.com/alex-karpenko/kube-lease-manager/pull/8)

#### Changed
- Improve integration tests by @alex-karpenko in [#6](https://github.com/alex-karpenko/kube-lease-manager/pull/6)
- Refactor file structure for readability by @alex-karpenko in [#7](https://github.com/alex-karpenko/kube-lease-manager/pull/7)

## [0.1.4] - 2024-07-08
### Details
#### Fixed
- Fix doc build dependency using additional feature by @alex-karpenko in [#5](https://github.com/alex-karpenko/kube-lease-manager/pull/5)

## [0.1.3] - 2024-07-08
### Details
#### Fixed
- Fix doc build dependency using hidden feature by @alex-karpenko in [#4](https://github.com/alex-karpenko/kube-lease-manager/pull/4)

## [0.1.2] - 2024-07-08
### Details
#### Added
- Add build script to fix doc build dependency by @alex-karpenko in [#3](https://github.com/alex-karpenko/kube-lease-manager/pull/3)

## [0.1.1] - 2024-07-08
### Details
#### Fixed
- Fix doc build dependency by @alex-karpenko in [#2](https://github.com/alex-karpenko/kube-lease-manager/pull/2)

## [0.1.0] - 2024-07-08
### Details
#### Changed
- First release by @alex-karpenko in [#1](https://github.com/alex-karpenko/kube-lease-manager/pull/1)

## New Contributors
* @alex-karpenko made their first contribution

[0.13.3]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.13.2..v0.13.3
[0.13.2]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.13.1..v0.13.2
[0.13.1]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.13.0..v0.13.1
[0.13.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.12.0..v0.13.0
[0.12.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.11.1..v0.12.0
[0.11.1]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.11.0..v0.11.1
[0.11.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.10.0..v0.11.0
[0.10.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.9.0..v0.10.0
[0.9.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.8.0..v0.9.0
[0.8.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.7.0..v0.8.0
[0.7.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.6.0..v0.7.0
[0.6.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.5.0..v0.6.0
[0.5.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.4.0..v0.5.0
[0.4.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.3.0..v0.4.0
[0.3.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.2.0..v0.3.0
[0.2.0]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.6..v0.2.0
[0.1.6]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.5..v0.1.6
[0.1.5]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.4..v0.1.5
[0.1.4]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.3..v0.1.4
[0.1.3]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.2..v0.1.3
[0.1.2]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.1..v0.1.2
[0.1.1]: https://github.com/alex-karpenko/kube-lease-manager/compare/v0.1.0..v0.1.1

<!-- generated by git-cliff -->
