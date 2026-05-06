# airflow-dags

EKS Airflow DAG 모음 — 네트워크 위협 탐지 CTI 파이프라인

## DAG 구성

```
repo-root/
├── dags/
│   ├── dag_unified_events_to_gold.py
│   ├── dag_gold_to_neo4j.py
│   └── dag_neo4j_to_rag.py
├── plugins/                
└── src/        helm value.yaml에서 extraEnv 항목 - name: PYTHONPATH 필요  value: /opt/airflow/dags/repo 추가
    ├── __init__.py
    ├── security_metadata/
    │   ├── __init__.py
    │   ├── aws_config.py   aws 설정
    │   └── mappings.py     CATEGORY_TO_CLASSTYPE , CLASSTYPE_SCORE_RANGE 등 위치
    ├── common/   
    │   ├── common_helper.py
    │   └── query_v1.py
    │  
    ├── gold_to_neo4j/
    │   
    ├── neo4_to_rag/
    │   ├── __init__.py
    │   ├── s3_route_helper.py
    │   ├── s3_streaming_writer.py
    │   ├── s3_tmp_helper.py
    │   └── prompt.py
    └── unified_to_gold/
        ├── __init__.py
        └── gold_parquet_route.py

```


| DAG | 스케줄 | 역할 |
|---|---|---|
| `unified_events_to_gold` | `*/10 * * * *` | Silver parquet → Gold parquet 전처리 |
| `gold_to_neo4j` | Asset 트리거 | Gold parquet → Neo4j 그래프 적재 |
| `neo4j_to_rag` | 외부 트리거 | Session gold → Groq RAG 위협 분석 |

---

## 파이프라인 흐름

```
Spark
  └── silver/common_records/ (parquet)
              ↓
unified_events_to_gold
  ├── wait_for_silver         S3KeysUnchangedSensor — silver 업로드 완료 감지
  ├── validate_input          레코드 수 검증
  ├── extract_sessions        session_gold parquet + _SUCCESS 생성
  │     ├── trigger_neo4j_to_rag     session_key 전달, 즉시 트리거
  │     └── extract_entities         병렬 진행
  │           └── extract_relations
  │                 └── report_stats     Asset emit → gold_to_neo4j 트리거
  │
  ├─────────────────────────────────────────────────────────────┐
  ↓                                                             ↓
gold_to_neo4j  (Asset 트리거)                       neo4j_to_rag  (즉시 트리거)
  ├── clear_graph                                     ├── resolve_session_gold_prefix
  ├── load_sessions                                   ├── load_session_gold
  ├── load_entities                                   ├── filter_whitelist
  ├── load_relations                                  ├── build_subgraphs
  ├── create_indexes                                  ├── run_rag_analysis
  └── report_stats                                    ├── save_rag_results
                                                      └── report_rag_stats
```

---

## S3 경로

```
s3://malware-project-bucket/
├── silver/common_records/dt=*/hour=*/minute_10=*/         # Spark 출력
├── gold/session_gold/dt=*/hour=*/minute_10=*/             # 세션 gold
├── gold/entity_gold/dt=*/hour=*/minute_10=*/              # 엔티티 gold
├── gold/relation_gold/dt=*/hour=*/minute_10=*/            # 관계 gold
└── rag_result/dt=*_hour=*_minute=*_rag_results.jsonl      # RAG 추론 결과
```

---

## Airflow Variables

| Key | 설명 |
|---|---|
| `NEO4J_URI` | Neo4j 접속 URI |
| `NEO4J_USER` | Neo4j 사용자명 |
| `NEO4J_PASSWORD` | Neo4j 비밀번호 |
| `GROQ_API_KEY` | Groq API 키 |
| `GROQ_MODEL` | 사용 모델 (기본값: `llama-3.3-70b-versatile`) |
| `CLEAR_GRAPH_ENABLED` | Neo4j 초기화 여부 (`true` / `false`) |

---

## 주요 특징

- **KST 기준** — 모든 ts 필드 및 `inference_datetime` KST ISO 형식
- **중복 처리 방지** — `_SUCCESS` 마커로 배치 처리 완료 여부 판단
- **Rate Limit 대응** — Groq RPM 초과 시 `llama-3.1-8b-instant` fallback 자동 전환
- **whitelist 필터** — IP / CIDR 기반 + suspicion score 30점 미만 세션 제외


---



# Threat Detection Dashboard

S3에 저장된 RAG 결과(JSONL)를 실시간으로 로드하여 네트워크 위협 세션을 분석·시각화하는 Streamlit 대시보드입니다.

---

## 주요 기능

- **실시간 데이터 로드**: S3 `rag_result/dt={날짜}/` 경로 하위의 JSONL 파일 전체를 30초마다 자동 갱신
- **위협 등급 분류**: 위협 점수 기반으로 상(80점+) / 중(60~80점) / 하(60점 미만) 3단계 분류
- **다양한 검색 필터**: 날짜, IP 주소, 위협 유형, 키워드(요약/권고 조치), 위협 등급 복합 필터링
- **위협 분석 보고서**: 필터링된 세션을 테이블 형태로 10개씩 페이지네이션 표시
- **세션 상세 정보**: 등급별 라디오 필터 + 20개씩 숫자 버튼 페이지네이션, expander로 세션별 상세 보기
- **Neo4j 연관 그래프**: 1-hop 이웃 노드를 카드 목록 및 pyvis 인터랙티브 그래프로 시각화

---

## 기술 스택

| 구분 | 기술 |
|------|------|
| 대시보드 | Streamlit |
| 데이터 소스 | AWS S3 (JSONL) |
| 그래프 DB | Neo4j |
| 그래프 시각화 | pyvis |
| 데이터 처리 | pandas |
| 인프라 | Docker / Docker Compose |

---

## 디렉토리 구조

```
streamlit/
├── app.py                  # 메인 대시보드 애플리케이션
├── main.py                 # 진입점
├── requirements.txt        # Python 의존성
├── pyproject.toml          # 프로젝트 메타데이터
├── Dockerfile
├── docker-compose.yml
├── config.toml             # Streamlit 서버 설정
├── .python-version         # pyenv Python 버전 고정
└── png/                    # 결과 이미지 리소스
```

---

## 환경변수 설정

프로젝트 루트에 `.env` 파일을 생성하고 아래 항목을 설정합니다.

```env
S3_BUCKET_NAME=your-bucket-name
S3_RAG_PREFIX=rag_result
KST_TZ=Asia/Seoul          # 선택사항 (기본값: Asia/Seoul)
```

> AWS 자격증명은 `~/.aws/credentials` 또는 IAM 역할(EKS 환경)로 제공합니다.

---

## 실행 방법

### 로컬 실행

```bash
pip install -r requirements.txt
streamlit run app.py
```

### Docker Compose

```bash
docker-compose up --build
```

서버는 기본적으로 `http://localhost:8501` 에서 접근 가능합니다.

---

## Streamlit 서버 설정 (`config.toml`)

```toml
[server]
headless = true
port = 8501
enableCORS = false
```

---

## 위협 점수 기준

LLM이 반환하는 raw 점수(80점 만점)를 100점 만점으로 정규화하여 등급을 부여합니다.

| 등급 | 점수 범위 | 색상 |
|------|-----------|------|
| 상 | 80점 이상 | 🔴 |
| 중 | 60점 이상 ~ 80점 미만 | 🟡 |
| 하 | 60점 미만 | 🟢 |

---

## S3 데이터 경로 규칙

```
s3://{S3_BUCKET_NAME}/{S3_RAG_PREFIX}/dt={YYYY-MM-DD}/hour={HH}_minute={MM}_rag_results.jsonl
```

각 JSONL 라인은 아래 구조를 따릅니다.

```json
{
  "uid": "세션 고유 ID",
  "inference_datetime": "추론 시각 (ISO 8601)",
  "session": { "src_ip": "...", "dest_ip": "...", "proto": "...", ... },
  "analysis": { "threat_type": "...", "summary": "...", "threat_score": 64, "recommended_action": "..." },
  "neighbors": [ { "rel_type": "CONNECTED_TO", "node_labels": ["IP"], "node_value": "...", ... } ]
}
```
