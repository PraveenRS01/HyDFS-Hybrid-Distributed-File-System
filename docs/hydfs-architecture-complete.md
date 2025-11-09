# HyDFS Complete Architecture Diagram

## Architecture Diagram with Full Module Structure

```mermaid
graph TB
    %% Styling
    classDef membershipStyle fill:#f3e5f5,stroke:#4a148c,stroke-width:3px
    classDef routingStyle fill:#fff3e0,stroke:#e65100,stroke-width:3px
    classDef fileStyle fill:#e8f5e9,stroke:#1b5e20,stroke-width:3px
    classDef clientStyle fill:#e1f5fe,stroke:#01579b,stroke-width:3px
    classDef serviceStyle fill:#fff9c4,stroke:#f57f17,stroke-width:3px
    classDef storageStyle fill:#fce4ec,stroke:#880e4f,stroke-width:2px

    %% Client
    CLI[CLIENT CLI<br/>Commands: create, append,<br/>merge, get, multiappend]:::clientStyle

    %% MODULE 1: MEMBERSHIP
    subgraph M1[MODULE 1: MEMBERSHIP]
        UDP[UDP SERVER<br/>Port: 5001<br/>Gossip Protocol]:::membershipStyle
        ML[MEMBERSHIP LIST<br/>Node States:<br/>ALIVE, SUSPECTED, FAILED]:::membershipStyle
        FD[FAILURE DETECTOR<br/>Heartbeat Monitoring]:::membershipStyle

        UDP <--> ML
        ML --> FD
        FD --> ML
    end

    %% MODULE 2: ROUTING
    subgraph M2[MODULE 2: ROUTING]
        RB[RING BUILDER<br/>SHA1 mod 2^64<br/>Sorted Node IDs]:::routingStyle
        FPR[FILE PLACEMENT<br/>RESOLUTION<br/>N=3 Successors]:::routingStyle

        RB --> FPR
    end

    %% MODULE 3: FILE OPS
    subgraph M3[MODULE 3: FILE OPS]
        TCP[TCP SERVER<br/>Port: 6001<br/>Request Router]:::fileStyle

        subgraph COORD[Coordinators]
            CC[Create<br/>Coordinator]:::fileStyle
            GC[Get<br/>Coordinator]:::fileStyle
            AC[Append<br/>Coordinator]:::fileStyle
            MC[Merge<br/>Coordinator]:::fileStyle
            MAC[MultiAppend<br/>Coordinator]:::fileStyle
        end

        subgraph HAND[Handlers]
            CH[Create<br/>Handler]:::fileStyle
            GH[Get<br/>Handler]:::fileStyle
            AH[Append<br/>Handler]:::fileStyle
            MH[Merge<br/>Handler]:::fileStyle
        end

        QM[QUORUM MANAGER<br/>N=3, W=2, R=2]:::fileStyle

        subgraph STOR[Storage Layer]
            DS[DISKSTORE<br/>File Data +<br/>Metadata]:::storageStyle
        end

        TCP --> COORD
        COORD --> QM
        TCP --> HAND
        HAND --> DS
    end

    %% BACKGROUND SERVICES
    subgraph SERVICES[BACKGROUND SERVICES]
        MS[MERGE SERVICE<br/>Periodic Consolidation<br/>Primary Only]:::serviceStyle
        RRS[RE-REPLICATION<br/>SERVICE<br/>Maintain N=3]:::serviceStyle
    end

    %% MAIN FLOWS
    CLI -->|File Commands| TCP

    %% Module 1 to Module 2
    M1 ==>|"MEMBERSHIP SNAPSHOT<br/>on join/leave/fail"| RB

    %% Module 2 to Services
    M2 ==>|"ROUTING CHANGE EVENT<br/>ring structure updated"| RRS

    %% Module 3 to Module 2 (Query)
    COORD <-->|"ResolveReplicas(filename)<br/>Returns 3 addresses"| FPR

    %% Background Services to Module 3
    MS -->|"Trigger Merge<br/>if append files exist"| MC
    RRS -->|"Replicate Files<br/>to new nodes"| TCP

    %% Module 2 to Background Services
    FPR -->|"Check Primary Status"| MS

    %% Internal Module 1 communication
    UDP -.->|"Gossip between<br/>all nodes"| UDP
```

## How to Add Module 3 Internal Structure

### Current Module 3 Components Shown:

1. **TCP SERVER (Port 6001)**
   - Entry point for all file operations
   - Routes requests to appropriate coordinators or handlers

2. **COORDINATORS (Client-Facing)**
   - **Create Coordinator**: Manages file creation across replicas
   - **Get Coordinator**: Retrieves files with quorum reads
   - **Append Coordinator**: Handles append operations with ordering
   - **Merge Coordinator**: 9-phase merge algorithm
   - **MultiAppend Coordinator**: Fire-and-trigger concurrent appends

3. **HANDLERS (Replica-Side)**
   - **Create Handler**: Processes create requests on replica
   - **Get Handler**: Reconstructs files (base + appends)
   - **Append Handler**: Writes append files and updates metadata
   - **Merge Handler**: Performs local file reconstruction

4. **QUORUM MANAGER**
   - Enforces N=3, W=2, R=2 parameters
   - Counts successful responses
   - Determines operation success/failure

5. **STORAGE LAYER (DiskStore)**
   - Manages file.data (base files)
   - Manages file.meta (metadata JSON)
   - Manages append_*.data (append files)

### To Recreate in draw.io:

#### Module 3 Box Structure:
```
┌─────────────────────────────────────────────┐
│           MODULE 3: FILE OPS                 │
├─────────────────────────────────────────────┤
│  ┌──────────────────┐                        │
│  │   TCP SERVER     │                        │
│  │   Port: 6001     │                        │
│  └────────┬─────────┘                        │
│           ├──────────────┐                   │
│  ┌────────▼─────────┐    │                  │
│  │  COORDINATORS    │    │                  │
│  │ ┌─────┬─────┐   │    │                  │
│  │ │Create│Get  │   │    │                  │
│  │ ├─────┼─────┤   │    ▼                  │
│  │ │Append│Merge│   │  HANDLERS             │
│  │ ├─────┼─────┤   │  ┌─────┬─────┐       │
│  │ │MultiAppend │   │  │Create│Get  │       │
│  │ └─────────────┘  │  ├─────┼─────┤       │
│  └────────┬─────────┘  │Append│Merge│       │
│           │            └─────┴─────┘        │
│           ▼                    │             │
│  ┌──────────────────┐         │             │
│  │  QUORUM MANAGER  │         │             │
│  │  N=3, W=2, R=2   │         ▼             │
│  └──────────────────┘  ┌──────────────┐    │
│                        │   DISKSTORE   │    │
│                        │  Files + Meta │    │
│                        └──────────────┘    │
└─────────────────────────────────────────────┘
```

## Key Architecture Points

### Event-Driven Flow:
1. **Node fails** → Module 1 detects → Emits **MembershipSnapshot**
2. MembershipSnapshot → Module 2 updates ring → Emits **Routing Change Event**
3. Routing Change → Re-replication Service → Migrates files to maintain N=3

### Query-Response Flow:
1. Client command → Module 3 Coordinator
2. Coordinator → Module 2: **ResolveReplicas(filename)**
3. Module 2 → Returns 3 replica addresses
4. Coordinator → Sends parallel requests to 3 replicas
5. Waits for quorum (W=2 or R=2)

### Background Processing:
1. **Merge Service**: Checks if node is primary, triggers merge if append files exist
2. **Re-replication Service**: Responds to routing changes, maintains 3 replicas

### Module Interactions:
- **Module 1 → Module 2**: Event (MembershipSnapshot)
- **Module 2 → Services**: Event (Routing Change)
- **Module 3 ↔ Module 2**: Query/Response (ResolveReplicas)
- **Services → Module 3**: Triggers (Merge, Re-replicate)

## System Parameters

| Parameter | Value | Description |
|-----------|-------|-------------|
| **N** | 3 | Number of replicas per file |
| **W** | 2 | Write quorum |
| **R** | 2 | Read quorum |
| **Ring Size** | 2^64 | Hash space for consistent hashing |
| **Hash Function** | SHA1 mod 2^64 | For both NodeID and FileID |
| **UDP Port** | 5001 | Gossip protocol |
| **TCP Port** | 6001 | File operations |

## Color Scheme for draw.io

- **Purple** (#F3E5F5): Module 1 (Membership)
- **Orange** (#FFF3E0): Module 2 (Routing)
- **Green** (#E8F5E9): Module 3 (File Operations)
- **Blue** (#E1F5FE): Client CLI
- **Yellow** (#FFF9C4): Background Services
- **Pink** (#FCE4EC): Storage Layer

## Arrow Types
- **Solid arrows (→)**: Direct function calls
- **Double arrows (⇒)**: Event emissions
- **Bidirectional (↔)**: Query/Response
- **Dotted (-.->)**: Internal communication (gossip)