# 💰 PayDay
### MSA 기반 Event-Driven 결제 및 정산 시스템

> 대규모 트래픽 환경에서 **데이터 정합성**과 **시스템 안정성**을 보장하는 마이크로서비스 아키텍처 기반 결제 플랫폼.  
> **스마트 더치페이**라는 복잡한 분산 트랜잭션 시나리오를 통해 기술적 해결 능력을 증명한다.


## 📌 목차

- [프로젝트 개요](#-프로젝트-개요)
- [핵심 목표](#-핵심-목표)
- [기술 스택](#-기술-스택)
- [요구사항 정의](#-요구사항-정의)
- [시스템 아키텍처](#-시스템-아키텍처)
- [프로젝트 구조](#-프로젝트-구조)

---

## 🧩 프로젝트 개요

단순한 1:1 결제를 넘어, **하나의 주문에 여러 참여자가 엮이는 그룹 결제(스마트 더치페이)** 환경에서 발생할 수 있는 데이터 불일치 문제를 기술적으로 해결한다.

| 문제 | 해결 전략 |
|------|-----------|
| 분산 환경에서의 트랜잭션 불일치 | SAGA 패턴 기반 보상 트랜잭션 |
| 동시 다발적 결제 요청 충돌 | Redis 분산 락 |
| 메시지 유실로 인한 정산 누락 | Transactional Outbox 패턴 |
| 네트워크 재시도로 인한 중복 결제 | Idempotency Key 검증 |


---

## 🎯 핵심 목표

### ✅ 데이터 정합성
SAGA 패턴(Choreography)을 통한 분산 트랜잭션의 **최종 일관성(Eventual Consistency)** 확보.  
결제 참여자 중 한 명이라도 실패 시 전체 흐름에 **보상 트랜잭션(Compensating Transaction)** 을 자동 실행한다.

### ⚡ 고가용성
Kafka를 활용한 서비스 간 결합도 해소 및 장애 격리. 한 서비스의 다운이 타 서비스로 전파되지 않는다.

### 🚀 성능 최적화
Redis 분산 락과 캐싱을 활용한 고성능 동시성 제어. Java 21 Virtual Threads로 높은 I/O 처리량을 달성한다.


---

## 🛠 기술 스택

### Application
| 분류 | 기술 |
|------|------|
| Language | Java 21 (Virtual Threads) |
| Framework | Spring Boot 3.3.x, Spring Cloud, Spring Batch |
| Build | Gradle (Multi-Module) |

### Data & Messaging
| 분류 | 기술 | 용도 |
|------|------|------|
| RDBMS | MySQL 8.0 | 주문·결제·정산 영속 데이터 |
| In-Memory | Redis | 분산 락, 세션 관리, 캐싱 |
| Message Broker | Apache Kafka | 이벤트 발행 및 구독 |

### Infrastructure
| 분류 | 기술 |
|------|------|
| Containerization | Docker, Docker Compose |
| 구성 방식 | Multi-Module Monorepo |

<br>

---

## 📝 요구사항 정의

### 기능적 요구사항 (Functional Requirements)

#### 스마트 더치페이 세션
- 방장이 주문 생성 시 **고유 세션 ID** 를 발급한다.
- 참여자별 실시간 결제 현황을 Redis 세션으로 관리한다.

#### All-or-Nothing 승인 로직
- 모든 참여자가 결제를 완료해야만 주문이 **최종 승인(APPROVED)** 된다.
- 한 명이라도 실패 시 전체 결제를 자동 **Rollback** 한다.

#### 동적 금액 분할
| 방식 | 설명 |
|------|------|
| 균등 분할 (1/N) | 총액을 참여자 수로 나누며, 소수점 오차를 방지한다 |
| 비율 분할 | 참여자별 지정 비율에 따라 금액을 배분한다 |
| 랜덤 몰빵 | 참여자 중 한 명에게 전체 금액을 랜덤 배정한다 |

#### 이벤트 기반 정산
- 결제 완료 이벤트(`PaymentCompletedEvent`)를 구독하여 **가맹점별 수수료 차감 정산 데이터**를 자동 생성한다.


### 비기능적 요구사항 (Non-Functional Requirements)

#### 멱등성 보장
- 네트워크 재시도 시에도 중복 결제가 발생하지 않도록 **Idempotency Key** 를 헤더에서 검증한다.

#### 메시지 신뢰성
- **Transactional Outbox 패턴**을 적용하여 DB 업데이트와 Kafka 메시지 발행의 **원자성** 을 보장한다.

#### 장애 복구
- 결제 실패 시 **보상 트랜잭션**을 실행하여 사용자 포인트 점유를 즉시 해제한다.


---

## 🏗 시스템 아키텍처

```
 Client
   │
   ▼
[payday-order]  ──(OrderCreatedEvent)──▶  [Kafka]
   │                                         │
   │ Session 관리                    ┌────────┴────────┐
   ▼                                 ▼                 ▼
[Redis]                     [payday-payment]   [payday-settlement]
   │                              │
   │ 분산 락                      │(PaymentCompletedEvent / FailedEvent)
   ▼                              ▼
  Lock                       [Kafka] ──▶ SAGA 보상 트랜잭션
```

**SAGA 흐름 요약 (Choreography)**

```
OrderCreated
    └─▶ PaymentRequested (참여자 1..N)
            ├─▶ [성공] PaymentCompleted
            │       └─▶ AllPaid? → OrderApproved → SettlementCreated
            └─▶ [실패] PaymentFailed
                    └─▶ CompensationTriggered → 전체 포인트 환불
```

<br>

---

## 📂 프로젝트 구조

```
payday/
│
├── payday-common/           # 공통 모듈
│   ├── entity/              # 공통 BaseEntity (Auditing)
│   ├── exception/           # 글로벌 예외 처리 및 에러 코드
│   ├── event/               # 도메인 이벤트 DTO (Kafka 메시지 계약)
│   └── util/                # 금액 계산, 날짜 유틸리티
│
├── payday-order/            # 주문 서비스
│   ├── session/             # 더치페이 세션 생성 및 Redis 관리
│   ├── orchestration/       # SAGA Orchestrator (참여자 상태 추적)
│   └── api/                 # 주문 생성 / 조회 REST API
│
├── payday-payment/          # 결제 서비스
│   ├── point/               # 포인트 차감 및 분산 락 처리
│   ├── idempotency/         # Idempotency Key 검증
│   ├── outbox/              # Transactional Outbox 발행자
│   └── api/                 # 결제 요청 / 취소 REST API
│
└── payday-settlement/       # 정산 서비스
    ├── consumer/            # PaymentCompletedEvent Kafka 컨슈머
    ├── batch/               # Spring Batch 일일 정산 집계 Job
    └── api/                 # 정산 조회 REST API
```


---

### Phase 1 — 아키텍처 설계 및 환경 구축 `진행 중`
- [ ] 멀티 모듈 프로젝트 구조 설계 (`order`, `payment`, `settlement`, `common`)
- [ ] 도메인 모델(Entity) 및 API 인터페이스 정의
- [ ] Kafka 및 Redis 인프라 환경 구축 (Docker Compose)

### Phase 2 — 스마트 더치페이 엔진 개발
- [ ] Redis 기반 그룹 결제 세션 관리 로직 구현
- [ ] 정밀한 금액 분할 Calculator 개발 (소수점 오차 처리 포함)
- [ ] SAGA 패턴 기반 참여자별 결제 및 보상 트랜잭션 구현

### Phase 3 — 정산 파이프라인 및 배치 고도화
- [ ] 결제 완료 이벤트 발행 및 정산 서비스 연동
- [ ] Spring Batch를 활용한 일일 가맹점 정산 합산 프로세스 구축
- [ ] Transactional Outbox 패턴 적용으로 메시지 유실 방지

### Phase 4 — 안정성 테스트 및 최적화
- [ ] Java 21 Virtual Threads를 활용한 동시성 처리 성능 테스트
- [ ] 분산 락을 이용한 포인트 차감 동시성 이슈 해결 및 검증
- [ ] 통합 테스트 및 장애 시나리오 시뮬레이션
