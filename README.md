# Data Engineer Study

데이터 엔지니어 과정 수업 자료를 모아 두고 나중에 다시 보며 공부하기 위한 저장소입니다.

## 과목 목차

| 폴더 | 기간 | 상태 | 주제 | 주요 내용 |
|---|---|---|---|---|
| [01_pybo](01_pybo) | 2026-09-10 | 수업 완료 | Django 기초 | 프로젝트/앱 생성, `urls.py` 라우팅, `HttpResponse`와 템플릿 렌더링 |
| [02_jsonpd](02_jsonpd) | 2026-10-06 | 수업 완료 | JSON → pandas | 딕셔너리/JSON 문자열·파일, 중첩 JSON 펼치기, CSV, pandas 선택·정리·merge·groupby, 파이프라인(h00~h10) |
| [03_dstd](03_dstd) | 2026-10-07 ~ | 수업 완료 | 데이터 표준화 · AI Ready Data | 원천 탐색, 표준사전·매핑표, 품질규칙·변환규칙, AS-IS/TO-BE 모델링, MySQL DDL (day01~day05) |
| [04_sparkcamp](04_sparkcamp) | 2026-10-20 ~ | 수업 중 | Apache Spark | DataFrame, 스키마, groupBy, 시간, join, Spark SQL, 시간 창, 정제, 파티션, Parquet, Delta, Streaming (s03~s20) |
| [05_kafkacamp](05_kafkacamp) | 2026-10-26 ~ | 수업 중 | Apache Kafka | Docker 구성, 토픽·파티션·키·오프셋, 프로듀서·컨슈머·그룹, 전달 보장, Spark·Delta 파이프라인, 성능 측정 (s02~s17, sH) |
| [06_mongocamp](06_mongocamp) | 2026-10-28 ~ | 수업 중 | MongoDB | 데이터베이스·컬렉션·문서, CRUD, 조건·배열, aggregate, 펼치기·결합, 문서 검증, 인덱스·백업 (STEP 03~14, 마무리 과제) |
| `07_myapp` (동기화 예정) | 2026-10-29 ~ | 프로젝트 생성 전 | React Native | 원본 `C:\myapp`에 수업 프로젝트가 들어올 예정. 구체적인 구성·진도는 프로젝트 생성 후 확인 |
| [08_mlcamp](08_mlcamp) | 2026-12-02 반영 | 수업 중 | 머신러닝·MLOps | 분류·회귀(s02~s13, sH) / 파트 2 배포 자료: MLflow·레지스트리·FastAPI·ONNX(p2_s02~s12, p2_sH). 실제 진도는 일별 기록 참조 |

- `04_sparkcamp/lab` 은 내가 푼 실습, `04_sparkcamp/answer` 는 정답입니다.
- `05_kafkacamp`도 `lab`과 `answer`로 나뉩니다. Python 파일은 셀 단위로, `.txt` 문제는 안내된 터미널에서 실습합니다. Docker 구성과 실행 명령은 [kafka1.yml](05_kafkacamp/kafka1.yml), [s02_docker.txt](05_kafkacamp/lab/s02_docker.txt)를 참고하세요.
- 두 과목의 `lab`에서 수업 시간에 넘어가 비어 있던 셀과 터미널 문제는 `answer` 정답을 기준으로 채웠고, `[보충]` 표시를 달았습니다. 그 아래 결과는 직접 실행한 값이 아니라 정답 파일의 기대 출력입니다. 보충하지 않은 셀이 내가 수업에서 직접 쓴 코드입니다. 그중 오타를 고친 줄에는 `[수정]` 주석으로 원래 값을 남겼습니다.
- `06_mongocamp`는 `연습`과 `정답`으로 나뉩니다. `.txt` 문제를 보면서 Compass의 MongoDB 쉘에서 명령을 실행하고, 작성한 명령을 연습 파일에 저장합니다. 수업 데이터는 회원 120건·주문 800건과 추가 메뉴 CSV 5건이며, 접속·설치 안내는 [시작하기](06_mongocamp/시작하기.md)에 있습니다. 목차의 범위는 배포 자료 구성이며 실제 완료 진도는 수업 종료 후 따로 기록합니다.
- `08_mlcamp`도 `lab`과 `answer`로 나뉩니다. 실습 데이터(`creditcard.csv`, `store-sales`)와 저장한 모델(`models/`)은 용량이 크고 내려받는 자료라 올리지 않습니다. 수업 폴더 `C:\mlcamp\data`에 따로 받아 둡니다. 파트 2의 패키지는 [requirements_p2.txt](08_mlcamp/requirements_p2.txt), 실습은 `lab/p2_*.py`, 정답은 `answer/p2_*.py`입니다. 12월 7일에는 STEP 02~05, 12월 8일에는 STEP 06~08 일부와 단건 예측 API를 작성했습니다. 남은 셀과 실제 등록 상태는 일별 기록에 남기며, 배포 자료 전체를 수업 완료로 해석하지 않습니다.
- React Native 수업 경로는 `C:\myapp`입니다. 2026-10-29 확인 시 빈 폴더이며, 이후 프로젝트가 생기면 `sync.ps1`로 `07_myapp`에 반영합니다. 패키지 설치·앱 실행은 원본에서 진행하고, `node_modules`·캐시·빌드 결과는 복사하지 않습니다.
- Spark STEP 03~14의 `lab`에는 각 셀의 목적과 함수 동작을 설명하는 `# [셀 설명]`, `# [동작]` 주석이 있습니다. 미작성 셀의 실습 의도와 현재 코드에서 확인할 점도 함께 적었습니다.
- 과목 오리엔테이션 슬라이드 등 강의 자료는 [class_materials](class_materials)에 있습니다.
- 실행 환경 준비는 각 폴더의 `시작하기` 문서와 [setup/hadoop.md](setup/hadoop.md)를 보세요.

## 완료한 과목 요약

2026-10-22 기준 Django, JSON/pandas, 데이터 표준화 수업을 마쳤습니다. 아래는 실습 코드와 수업 자료를 바탕으로 정리한 복습용 요약입니다. 이후 과목도 수업이 끝나면 이곳에 요약을 추가합니다.

### 01. Django 기초 — 요청을 받아 응답하기

**학습 흐름:** 프로젝트와 앱 구성 → URL 연결 → 뷰 함수 실행 → 문자열 또는 HTML 응답.

- 프로젝트의 `urls.py`가 요청 주소를 뷰 함수에 연결합니다. `/test/`는 `views.index`, `/tt/`는 `views.tt`로 이어집니다.
- `HttpResponse()`로 문자열을 바로 반환하고, `render()`로 `templates/html/test.html`을 읽어 HTML을 반환하는 두 방식을 실습했습니다.
- **복습 포인트:** 주소를 추가할 때 URL 설정, 뷰 함수, 템플릿 경로가 어떻게 이어지는지 따라가 봅니다.
- **다시 볼 파일:** [URL 설정](01_pybo/main/main/urls.py), [뷰 함수](01_pybo/main/app/views.py), [HTML 템플릿](01_pybo/main/app/templates/html/test.html).

### 02. JSON → pandas — 중첩 데이터를 분석용 표로 만들기

**학습 흐름:** JSON 읽기·쓰기 → 중첩 구조 탐색 → 주문 상품 단위로 펼치기 → CSV와 DataFrame → 정제 → 결합·집계 → 파일과 그래프 저장.

- **JSON과 표의 차이:** `json.dumps/loads`는 문자열, `json.dump/load`는 파일을 다룹니다. 중첩된 주문의 `items`를 펼칠 때는 한 행을 주문 상품 한 개로 정하고, 반복문 또는 `pd.json_normalize(record_path="items", meta=...)`를 사용합니다.
- **선택과 정제:** `loc`, 조건식의 `&`·`|`와 괄호로 행과 열을 고릅니다. `drop_duplicates()`, `pd.to_numeric()`·`pd.to_datetime()`의 `errors="coerce"`로 중복과 변환 실패를 확인하고, 판단하기 어려운 행은 격리합니다.
- **결합과 집계:** 상품 정보는 `merge()`로 붙이고 `validate="many_to_one"`으로 키 중복을 검사합니다. 결제 완료 주문의 수량과 금액을 `groupby().agg()`로 집계한 뒤 CSV와 그래프로 저장합니다.
- **복습 포인트:** 주문 수와 주문 상품 행 수를 구분합니다. 중복 제거 키를 잘못 고르면 정상 행이 사라지고, 결합 대상의 키가 중복되면 행 수와 매출이 늘어납니다. 정제 후에는 `원본 = 중복 + 격리 + 정상` 건수를 확인합니다.
- **다시 볼 파일:** [중첩 펼치기](02_jsonpd/h04_flatten.py), [pandas와 json_normalize](02_jsonpd/h06_pandas_first.py), [정제와 격리](02_jsonpd/h08_clean.py), [merge·groupby](02_jsonpd/h09_merge_group.py), [전체 파이프라인](02_jsonpd/h10_pipeline.py).

### 03. 데이터 표준화 · AI Ready Data — 업무 기준을 규칙과 모델로 옮기기

**학습 흐름:** 회원·주문·상품 원천 탐색 → 표준사전·매핑표 → 품질 진단·변환 규칙 → AS-IS/TO-BE 모델 → MySQL DDL과 적재.

| 일차 | 핵심 내용 | 복습할 실습 |
|---|---|---|
| 1일차 | 인코딩·자료형·빈 값·중복·표기 혼재를 확인하고 원천의 의미 파악 | [원천 탐색](03_dstd/notebooks/day01_탐색.py) |
| 2일차 | 단어·도메인·용어·코드 표준을 정하고 원천 컬럼·코드와 대응 | [표준사전과 매핑표](03_dstd/notebooks/day02_표준사전.py) |
| 3일차 | 품질 문제를 진단하고 변환·제거·제외·격리 기준과 적용 순서 정의 | [품질규칙](03_dstd/notebooks/day03_품질규칙.py) |
| 4일차 | 한 행의 의미, 식별자 후보, 데이터 간 관계를 확인해 모델 작성 | [모델링](03_dstd/notebooks/day04_모델링.py) |
| 5일차 | 원천 스테이징, PK·FK 제약조건, DDL 검사, 정제 데이터 적재와 JOIN 건수 확인 | [DDL과 적재](03_dstd/notebooks/day05_DDL.py) |

- **표준화의 기준:** 컬럼 이름과 값은 [업무설명서](03_dstd/docs/업무설명서.md)와 [원천데이터 정의서](03_dstd/docs/원천데이터_정의서.md)를 근거로 해석합니다. 고객번호 같은 식별자는 문자열로 읽어 앞의 0을 보존합니다.
- **품질 처리:** 완전히 같은 중복은 제거하고, 업무상 분석 대상이 아닌 행은 제외하며, 판단할 수 없는 값은 사유와 함께 격리합니다. 변환 규칙은 [rules.py](03_dstd/src/rules.py)에서 확인하고 원천 건수와 처리 결과의 합계를 맞춰 봅니다.
- **모델링과 집계:** 주문 한 건과 주문 항목 한 줄을 구분합니다. 주문번호만으로 항목을 식별할 수 있는지, 주문 단위 배송비를 항목마다 더하고 있지는 않은지 확인합니다. PK·FK와 JOIN도 이 기준에 맞춰 검토합니다.
- **복습 자료:** [산출물 이름과 검사기 안내](03_dstd/시작하기.md), [표준사전·규칙·모델·DDL 양식](03_dstd/templates). `docs/AS-IS품질보고서.md`는 강사 배포 완성 예시이므로 품질 보고서 작성 방식을 참고할 때 활용합니다.

## 일별 기록

수업한 날의 요약은 [daily-log](daily-log)에 날짜별로 있습니다 (2026-10-22부터).

- [2026-10-22 — Spark SQL · 시간 창 · 정제 · 파티션과 셔플](daily-log/2026-10-22.md): STEP 11~14 실습 내용, 남은 셀과 복습 포인트, 다음 진도(STEP 15).
- [2026-10-23 — Parquet 저장 · Delta Lake 기본 · 종합 문제 복습](daily-log/2026-10-23.md): STEP 15·16과 종합 문제 일부, Delta 장부의 반복 실행 내역, 남은 셀과 복습 포인트.
- [2026-10-26 — Kafka 시작 · 토픽과 파티션 · 프로듀서와 컨슈머](daily-log/2026-10-26.md): 사용자 확인 기준 STEP 07까지, 컨슈머 그룹·오프셋·커밋 복습, 다음 진도(STEP 08 키 설계).
- [2026-10-27 — Kafka 키 설계 · 로그 재생 · Spark 연동](daily-log/2026-10-27.md): STEP 08·09·12~14의 작성 범위, 토픽·옵션 오타와 남은 셀, 시간 창·체크포인트 복습.

- [2026-12-07 — MLflow 첫 기록 · 실험 비교 · 모델 로깅](daily-log/2026-12-07.md): 파트 2 STEP 02~05 작성 범위, 실제 실행 기록과 남은 셀, 배포 자료와 수업 진도 구분.
- [2026-12-08 — 모델 레지스트리 · FastAPI · 단건 예측 API](daily-log/2026-12-08.md): STEP 06~08 작성 범위, 실제 버전·별명 차이, 입력 검증과 남은 셀.

## 작업 흐름

수업은 가상환경·경로 문제로 `C:\pybo`, `C:\jsonpd`, `C:\dstd`, `C:\sparkcamp`, `C:\kafkacamp`, `C:\mongocamp`, `C:\myapp`, `C:\mlcamp` 에서 진행합니다.
이 저장소에는 [sync.ps1](sync.ps1)로 복사해서 올립니다.

```powershell
powershell -ExecutionPolicy Bypass -File .\sync.ps1
git status
git add -A
git commit -m "2026-10-22 수업 반영"
git push
```

- `sync.ps1`은 원본 폴더를 미러링합니다 (원본에서 지운 파일은 저장소에서도 지워집니다).
- 가상환경(`.venv`), `__pycache__`, Spark·Kafka 실행 결과(`out`, `tmp`, `spark-warehouse`, `lake`, `chk`), 라이브러리 폴더(`ivy`, `jars`), `db.sqlite3`, `.env`, `exe/dll`은 복사하지 않습니다.
- MongoDB의 `backup` 폴더는 백업·내보내기 결과이므로 동기화와 Git 추적에서 제외합니다.
- 머신러닝의 `data/`·`models/`와 MLflow 생성 결과(`mlartifacts/`, `mlruns/`, `mlflow.db` 및 보조 파일)는 원본에 둡니다. 실험 기록 `logs/experiments.csv`는 복습 자료로 보관합니다.
- React Native의 `node_modules`, `.expo`, `.metro-cache`, `.gradle`, `Pods`, `build`, `dist`와 로컬 환경·서명·배포 파일은 제외합니다. 소스와 패키지 명세·잠금 파일은 동기화합니다.
- 새 과목이 생기면 `sync.ps1`의 `$Map`에 `'C:\새폴더' = '08_새폴더'` 한 줄을 추가합니다.

## AI 에이전트용 안내

에이전트(Claude Code, Codex 등)가 따를 규칙, 구조, 일별 기록 양식은 [AGENTS.md](AGENTS.md)에 있습니다.
