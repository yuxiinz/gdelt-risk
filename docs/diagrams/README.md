# Architecture & UML Diagrams

The UML diagrams are generated from PlantUML source code (`*.puml`) into vector SVGs (`*.svg`) using PlantUML's headless Smetana layout engine. The data-flow overview is a hand-written SVG; edit it directly.

| Diagram | UML Type | SVG | Source |
| --- | --- | --- | --- |
| Data Flow: Sources to Dashboard | Overview (not UML) | [data_flow.svg](data_flow.svg) | hand-written SVG |
| Three-Tier Lambda Architecture | Deployment & Component | [architecture.svg](architecture.svg) | [architecture.puml](architecture.puml) |
| Core Classes & Module Dependencies | UML Class Diagram | [uml_classes.svg](uml_classes.svg) | [uml_classes.puml](uml_classes.puml) |
| Hand-off, 15-min Loop & News Backfill | UML Sequence Diagram | [uml_sequence_live.svg](uml_sequence_live.svg) | [uml_sequence_live.puml](uml_sequence_live.puml) |
| Causal v2 Scoring & Backtest Evaluation | UML Activity Diagram | [uml_scoring_activity.svg](uml_scoring_activity.svg) | [uml_scoring_activity.puml](uml_scoring_activity.puml) |
| Alert Hysteresis, Producer Wait & Idempotency | UML State Machine | [uml_state_machines.svg](uml_state_machines.svg) | [uml_state_machines.puml](uml_state_machines.puml) |

## Regenerating SVGs

```bash
java -Djava.awt.headless=true -jar plantuml.jar -tsvg docs/diagrams/*.puml
```

---

## 0. Data Flow

![Data flow from the data sources to the dashboard](data_flow.svg)

## 1. System Architecture

![System Architecture](architecture.svg)

## 2. Core Class & Module Architecture

![UML Class Diagram](uml_classes.svg)

## 3. Runtime Sequence

![UML Sequence Diagram](uml_sequence_live.svg)

## 4. Causal Scoring Pipeline & Evaluation

![UML Activity Diagram](uml_scoring_activity.svg)

## 5. Operational State Machines

![UML State Machines](uml_state_machines.svg)
