# Kache 빌드 캐시

Kache 2.5.0은 Rust 컴파일 결과를 재사용해 빌드 시간을 줄입니다. Cargo의 `target` 캐시를 대체하는 컴파일 캐시이며, Velorix의 Foyer 런타임 캐시와는 무관합니다. 로컬 사용은 선택 사항이고, 설치만으로 활성화되지 않습니다.

## 설치와 사용

macOS ARM64 또는 Linux x86_64에서 저장소 루트 기준으로 설치합니다. 설치기는 릴리스 버전과 SHA-256을 고정하고, 아카이브 무결성과 파일 구성을 검사합니다. 기본 설치 위치는 `~/.local/lib/kache/2.5.0`이며 `--install-root DIR`로 상위 경로를 바꿀 수 있습니다. 같은 버전이 이미 있으면 파일이 일치할 때만 재사용하고, 다른 내용이면 덮어쓰지 않습니다.

```sh
sh scripts/install-kache.sh --help
sh scripts/install-kache.sh
RUSTC_WRAPPER="$HOME/.local/lib/kache/2.5.0/kache" cargo check
```

설치기는 사용자 셸이나 Cargo 전역 설정을 수정하지 않습니다. Kache를 사용하려는 명령에 `RUSTC_WRAPPER`를 지정하세요. 첫 빌드 후 같은 명령을 다시 실행하고 `kache stats --last-build`에서 hit 통계를 확인할 수 있습니다.

## CI와 비활성화

GitHub Actions의 MSRV, Clippy, 테스트, Rhiza backend, benchmark smoke job에서는 고정된 kache-action 커밋이 Kache 2.5.0을 설치합니다. `rust-cache`는 Cargo registry와 설치된 도구만 보관하고, Kache가 컴파일 결과를 맡습니다. 현재 S3/R2 원격 캐시는 설정하지 않았으므로 action은 GitHub Actions 캐시를 저장소로 사용합니다.

현재 명령만 우회하려면 다음처럼 실행합니다.

```sh
KACHE_DISABLED=1 RUSTC_WRAPPER="$HOME/.local/lib/kache/2.5.0/kache" cargo check
```

영구 제거는 설치한 `<install-root>/2.5.0` 디렉터리를 삭제하고, 셸 설정이나 명령에 추가한 `RUSTC_WRAPPER` 지정이 있다면 그 설정만 제거합니다. 설치기는 설정을 자동 변경하지 않습니다.

## 지원 범위

로컬 설치기는 macOS ARM64와 Linux x86_64만 지원합니다. Windows, Linux ARM64, macOS Intel 및 기타 플랫폼은 포함하지 않습니다. CI action의 플랫폼 지원 범위와 로컬 설치기의 지원 범위는 다를 수 있습니다.
