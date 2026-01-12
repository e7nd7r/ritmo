---
title: "DES-015: DAG Visualization TUI"
date: 2026-01-11
status: approved
iteration: 2
author: Pergamini Team
tags: [design, orchestrator, tui, visualization, ratatui]
priority: medium
epic: EPIC-005
related_designs: [DES-008]
changelog:
  - 2026-01-11 (v2): Approved - Canvas-based rendering, widget architecture, library prerequisites
  - 2026-01-11 (v1): Initial draft
---

# DES-015: DAG Visualization TUI

## Overview

The `playground status` command needs an interactive terminal UI that visualizes DAG execution in real-time. Instead of a static text list of tasks, the TUI will render the DAG structure graphically, showing tasks as nodes connected by dependency edges. Users can navigate the graph using vim-style keybindings and view detailed information about each task.

This design addresses the challenge of understanding complex DAG executions where task relationships, parallel execution paths, and failure propagation are difficult to grasp from flat text output.

## Goals

1. **Visual DAG rendering** - Display tasks as nodes with edges showing dependencies
2. **Real-time monitoring** - Auto-refresh as execution progresses, tasks start/complete/fail
3. **Status indication** - Show task state using colors, nerd font icons, and text
4. **Interactive navigation** - Vim motions (h/j/k/l) and arrows to move between tasks
5. **Task detail view** - Display selected task's full information (attempts, errors, timing)
6. **Complex DAG support** - Handle DAGs with 20+ tasks using efficient layout algorithms
7. **Non-interactive fallback** - `--no-ui` flag for JSON/YAML snapshot output
8. **Historical execution viewing** - View past executions (server mode only)

## Non-Goals

- CI/CD integration (playground is for testing/debugging)
- Remote execution monitoring (server mode is separate)
- DAG editing or modification through the TUI
- Persisting TUI preferences/settings

---

## Problem Analysis

### Current State

The `playground status` command is a stub that prints a placeholder message. The original design (from the Trello card) proposed a simple text-based list:

```
$ playground status <execution-id>
Execution: 01234567-89ab-cdef-0123-456789abcdef
DAG: order_workflow (v1.0)
Status: Failed

Tasks:
  ✓ validate_order: Completed (1.2s)
  ✓ check_inventory: Completed (2.1s)
  ✗ charge_payment: Failed - "Payment gateway timeout"
  ○ send_confirmation: Pending (blocked)
```

### Limitations of Text-Based Output

1. **No structure visibility** - Can't see which tasks depend on which
2. **Parallel paths unclear** - Hard to understand concurrent execution
3. **Failure impact hidden** - Not obvious which tasks are blocked by a failure
4. **Navigation difficulty** - Long task lists require scrolling
5. **No live updates** - Must re-run command to see progress

### Complex DAG Example

Consider a DAG with fan-out and fan-in patterns:

```
                    [validate]
                        │
          ┌─────────────┼─────────────┐
          │             │             │
          ▼             ▼             ▼
     [inventory]   [payment]    [shipping]
          │             │             │
          │             ▼             │
          │       [notification]      │
          │             │             │
          └─────────────┼─────────────┘
                        │
                        ▼
                   [complete]
```

A flat list loses this structural information entirely.

### Technical Challenges

1. **DAG Layout Algorithm** - Positioning nodes to minimize edge crossings and maximize readability
2. **Terminal Constraints** - Limited screen real estate, varying terminal sizes
3. **Edge Routing** - Drawing connections between nodes without overlap
4. **Real-time Updates** - Efficiently refreshing UI as task states change
5. **Large DAG Handling** - Scrolling, zooming, or focusing for DAGs that don't fit on screen

---

## Research Findings

### ratatui Capabilities

**Canvas Widget**: ratatui provides a `Canvas` widget that supports:
- Drawing lines from `(x1, y1)` to `(x2, y2)` with configurable colors
- Rectangles and circles for node shapes
- Custom shapes via the `Shape` trait
- Floating-point coordinates with configurable bounds (`x_bounds`, `y_bounds`)
- Braille markers for high-resolution drawing

**Layout System**: The `Layout` struct supports:
- Vertical/horizontal splits with `Constraint::Percentage`, `Constraint::Length`, `Constraint::Fill`
- Nested layouts for complex UI structures
- Clean separation of header, main content, sidebar, and footer areas

**Scrolling**: `ScrollbarState` provides:
- Position tracking (`position`, `next`, `prev`, `first`, `last`)
- Content length and viewport size management
- Scroll direction support (Up, Down, PageUp, PageDown)

**Event Handling**: Via crossterm:
- Keyboard events (`KeyCode::Char`, arrows, etc.)
- Key press/release detection
- Non-blocking event polling

### Sugiyama Algorithm (Layered Graph Drawing)

The [Sugiyama method](https://en.wikipedia.org/wiki/Layered_graph_drawing) is the standard approach for drawing hierarchical graphs. It works in 4 phases:

1. **Cycle Removal** - Reverse edges to make the graph acyclic (our DAGs are already acyclic)
2. **Layer Assignment** - Assign nodes to horizontal layers based on dependencies
3. **Crossing Reduction** - Reorder nodes within layers to minimize edge crossings
4. **Coordinate Assignment** - Assign x-coordinates to nodes

For our use case (DAGs with 5-30 nodes), a simplified implementation is sufficient:
- Layer assignment via topological sort
- Barycenter heuristic for crossing reduction
- Median positioning for x-coordinates

### Event-Based Architecture (from trelloui)

Reference implementation: `~/repos/trelloui` provides a working TUI with event-driven architecture.

**Current Pattern (trelloui)**:
```rust
// Event enum with user input + async data events
pub enum Event {
    Key(KeyEvent), Quit, Next, Previous, Select, Back, Refresh,
    NavigateToPage(Page),
    WorkspacesLoaded(Vec<Workspace>),  // Async result
    BoardsLoaded(Vec<Board>),           // Async result
}

// Main loop: render → process events → update → check exit
loop {
    terminal.draw(|frame| app.render(frame))?;
    while let Some(event) = event_receiver.try_recv() {
        app.handle_event(event)?;
    }
    app.update()?;
    if app.should_quit() { break; }
    tokio::time::sleep(Duration::from_millis(16)).await; // ~60 FPS
}

// Component trait with event bubbling
pub trait Component {
    fn handle_event(&mut self, event: Event) -> Result<Option<Event>>;
    fn render(&mut self, frame: &mut Frame, area: Rect);
    fn update(&mut self) -> Result<()> { Ok(()) }
}
```

**Key Patterns**:
1. **Thread-based I/O separation** - Blocking keyboard input in dedicated thread
2. **Channel communication** - Events flow via `tokio::sync::mpsc`
3. **Event bubbling** - Components return `Some(event)` to bubble up, `None` to consume
4. **Async-to-sync bridge** - Async API calls spawn tasks that send result events

### Architectural Improvements for DAG TUI

Based on [The Elm Architecture (TEA)](https://ratatui.rs/concepts/application-patterns/the-elm-architecture/) and [tui-realm](https://github.com/veeso/tui-realm), we propose these improvements:

#### 1. Message/Command Separation (TEA Pattern)

Separate pure state updates (Messages) from side effects (Commands):

```rust
// Messages = synchronous state changes (pure)
pub enum Message {
    SelectTask(Uuid),
    ToggleDetailPanel,
    SetViewport { x: f64, y: f64 },
    UpdateExecution(DagExecution),
    SetError(String),
}

// Commands = async side effects that produce Messages
pub enum Command {
    FetchExecution(Uuid),
    StartAutoRefresh { interval: Duration },
    StopAutoRefresh,
}

// Update returns (new_state, commands_to_execute)
fn update(state: State, msg: Message) -> (State, Vec<Command>) {
    match msg {
        Message::SelectTask(id) => {
            let new_state = state.with_selected(id);
            (new_state, vec![])  // No side effects
        }
        // ...
    }
}
```

**Benefits**: Testable, predictable, enables undo/redo.

#### 2. Action Queue with Priority

Process user input before async data updates using a priority queue:

```rust
use std::cmp::Ordering;
use std::collections::BinaryHeap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    High = 0,   // User input (immediate response)
    Normal = 1, // Data updates, navigation
    Low = 2,    // Background tasks, analytics
}

#[derive(Debug)]
pub struct PrioritizedEvent {
    pub priority: Priority,
    pub sequence: u64,  // FIFO within same priority
    pub event: Event,
}

impl Ord for PrioritizedEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        // Lower priority value = higher priority (High=0 first)
        // For same priority, lower sequence = first (FIFO)
        (self.priority as u8, self.sequence)
            .cmp(&(other.priority as u8, other.sequence))
            .reverse()
    }
}

pub struct EventQueue {
    queue: BinaryHeap<PrioritizedEvent>,
    sequence: u64,
}

impl EventQueue {
    pub fn push(&mut self, event: Event, priority: Priority) {
        self.queue.push(PrioritizedEvent {
            priority,
            sequence: self.sequence,
            event,
        });
        self.sequence += 1;
    }

    pub fn pop(&mut self) -> Option<Event> {
        self.queue.pop().map(|p| p.event)
    }
}
```

**Benefits**: Responsive UI even during heavy data loading, single queue structure.

#### 3. Component Lifecycle Hooks

Add proper mount/unmount for resource management:

```rust
pub trait Component {
    fn handle_event(&mut self, event: Event) -> Result<Option<Event>>;
    fn render(&mut self, frame: &mut Frame, area: Rect);
    fn update(&mut self) -> Result<()> { Ok(()) }

    // Lifecycle hooks
    fn on_mount(&mut self) -> Vec<Command> { vec![] }  // Start subscriptions
    fn on_unmount(&mut self) { }                       // Cleanup resources
    fn on_focus(&mut self) { }
    fn on_blur(&mut self) { }
}
```

**Benefits**: Clean resource management, subscription handling.

#### 4. Error Events and User Feedback

Add explicit error handling in event system:

```rust
pub enum Event {
    // ... existing events ...

    // Error handling
    Error { message: String, recoverable: bool },
    Toast { message: String, level: ToastLevel },
    ClearToast,
}

pub enum ToastLevel { Info, Warning, Error }
```

**Benefits**: User sees errors, can retry operations.

#### 5. Subscription System

Components subscribe to state changes instead of polling:

```rust
pub struct Subscription {
    pub id: Uuid,
    pub interval: Option<Duration>,  // For periodic refresh
    pub command: Command,            // What to do
}

impl App {
    fn manage_subscriptions(&mut self) {
        for sub in &self.subscriptions {
            if sub.should_trigger() {
                self.command_queue.push(sub.command.clone());
            }
        }
    }
}
```

**Benefits**: Auto-refresh execution status, clean unsubscription on unmount.

### DAG Execution Status: Gap Analysis

**Reference**: See `.nvim/explanations/dag-execution-status.json` for interactive code walkthrough.
**Related**: `.nvim/explanations/macro-to-dag-flow.json` explains how tasks flow from macros to runtime.

The orchestrator has all the data needed for visualization, but **no single method returns everything** the TUI requires:

| Data | Available | Source | Method |
|------|-----------|--------|--------|
| Overall status | ✅ | `DagExecution` | `Scheduler::get_execution()` |
| Task statuses | ✅ | `Vec<TaskState>` | `Scheduler::get_task_states()` |
| Task dependencies | ❌ | `TaskGraph` | Only from DAG definition |

**Current Flow** (`Runner::get_status()`):
```rust
// apps/orchestrator-playground/src/runner.rs:169-174
pub async fn get_status(&self, execution_id: &Uuid) -> Result<Option<DagExecution>, RunnerError> {
    Ok(self.scheduler.get_execution(execution_id).await?)
}
```

This returns `DagExecution` with overall progress but **not** individual task states or dependencies.

**The Problem**: To draw the DAG graph, the TUI needs:
1. **Nodes**: Task names with status/timing (from `TaskState`)
2. **Edges**: Dependencies (from `TaskGraph.depends_on`)
3. **Progress**: Overall execution status (from `DagExecution`)

### Prerequisites: Orchestrator Library Changes

Before implementing the TUI, the orchestrator library needs these changes:

#### 1. Add `depends_on` to TaskState

Store task dependencies at execution creation time:

```rust
// libs/orchestrator/src/state.rs
pub struct TaskState {
    // ...existing fields...

    /// Task state IDs this task depends on.
    /// Resolved at schedule time from TaskDefinition.depends_on.
    /// References other TaskState.id (Uuid) values in the same execution.
    pub depends_on: Vec<Uuid>,
}
```

#### 2. Generate UUIDs in Topological Order

Parent tasks must have earlier UUIDv7 timestamps than dependent tasks. This allows `ORDER BY id` to return topological order naturally.

#### 3. Use Monotonic UUID Generation (ContextV7)

UUIDv7 has millisecond precision. Multiple UUIDs generated in a tight loop could share the same timestamp. Use `ContextV7` to ensure monotonicity:

```rust
// libs/orchestrator/src/orchestration/initialization.rs
use uuid::{ContextV7, Timestamp, Uuid};

pub async fn initialize_execution<B: StorageBackend>(
    backend: &B,
    dag: &Dag,
    config: &SchedulerConfig,
) -> Result<DagExecution, SchedulerError> {
    let execution_id = Uuid::now_v7();
    let now = Utc::now();

    // Topologically sort tasks (parents before dependents)
    let sorted_tasks = dag.topological_sort();

    // Generate UUIDs in topological order with monotonic context
    let context = ContextV7::new();
    let mut task_id_to_uuid: HashMap<TaskId, Uuid> = HashMap::new();

    for task in &sorted_tasks {
        let ts = Timestamp::now(&context);
        let uuid = Uuid::new_v7(ts);
        task_id_to_uuid.insert(task.id, uuid);
    }

    // Create TaskStates with resolved depends_on
    let task_states: Vec<TaskState> = sorted_tasks
        .iter()
        .map(|task| TaskState {
            id: task_id_to_uuid[&task.id],
            dag_execution_id: execution_id,
            task_id: task.id,
            task_name: task.name.clone(),
            status: TaskStatus::Pending,
            // Resolve TaskId dependencies to TaskState UUIDs
            depends_on: task.depends_on
                .iter()
                .map(|dep_id| task_id_to_uuid[dep_id])
                .collect(),
            // ...rest of fields
        })
        .collect();

    // Store execution and task states...
}
```

**Benefits:**
- `ORDER BY task_state.id` returns topological order
- Parent UUIDs are always < child UUIDs (guaranteed by ContextV7)
- Dependencies stored with execution (survives DAG registry changes)
- Natural database sorting for visualization

#### 4. Add `get_execution_graph()` to Scheduler

```rust
// libs/orchestrator/src/scheduler/queries.rs

/// Combined view for TUI visualization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionGraph {
    pub execution: DagExecution,
    pub tasks: Vec<TaskState>,  // Now includes depends_on field
}

impl<B, E, R> Scheduler<B, E, R> {
    /// Get complete execution state for visualization.
    pub async fn get_execution_graph(
        &self,
        execution_id: &Uuid,
    ) -> Result<Option<ExecutionGraph>, SchedulerError> {
        let execution = self.get_execution(execution_id).await?;
        let Some(execution) = execution else { return Ok(None) };

        // TaskState now includes depends_on - no need to join with TaskGraph
        let tasks = self.get_task_states(execution_id).await?;

        Ok(Some(ExecutionGraph { execution, tasks }))
    }
}
```

#### 5. Verify/Add `Dag::topological_sort()`

Ensure the DAG has a method to return tasks in topological order:

```rust
// libs/orchestrator/src/dag.rs
impl Dag {
    /// Returns tasks in topological order (parents before dependents).
    pub fn topological_sort(&self) -> Vec<&TaskDefinition> {
        // Kahn's algorithm or DFS-based topological sort
    }
}
```

---

## Chosen Approach: Canvas-Based Graph Rendering

Use ratatui's Canvas widget to draw nodes as rectangles, edges as lines, and text labels in a coordinate space.

```
┌─────────────────────────────────────────────────────────────────────────┐
│ DAG: order_workflow (v1.0)  Status: Running  Elapsed: 5.2s              │
├─────────────────────────────────────────────┬───────────────────────────┤
│                                             │  [validate_order]         │
│                                             │                           │
│           ┌───────────────┐                 │  Status: Completed ✓      │
│           │   validate    │                 │  Duration: 1.2s           │
│           │      ✓        │                 │  Attempts: 1/3            │
│           └───────┬───────┘                 │  Started: 10:23:01        │
│       ┌───────────┼───────────┐             │  Finished: 10:23:02       │
│       │           │           │             │                           │
│       ▼           ▼           ▼             │  Output:                  │
│  ┌─────────┐ ┌─────────┐ ┌─────────┐        │  {"valid": true}          │
│  │inventory│ │ payment │ │shipping │        │                           │
│  │    ✓    │ │    ⧗    │ │    ○    │        │                           │
│  └────┬────┘ └────┬────┘ └────┬────┘        │                           │
│       │           │           │             │                           │
│       └───────────┼───────────┘             │                           │
│                   ▼                         │                           │
│           ┌───────────────┐                 │                           │
│           │   complete    │                 │                           │
│           │      ○        │                 │                           │
│           └───────────────┘                 │                           │
│                                             │                           │
├─────────────────────────────────────────────┴───────────────────────────┤
│ [h/j/k/l] Navigate  [Enter] Details  [r] Refresh  [q] Quit              │
└─────────────────────────────────────────────────────────────────────────┘
```

**Why Canvas**:
- Precise coordinate control for complex layouts
- Handles edge routing and line drawing natively
- Supports text rendering via `Label` in the Canvas context
- Scales well with Braille markers for higher resolution
- Sugiyama layout algorithm maps naturally to Canvas coordinates

### Discarded Alternatives

**Unicode Box-Drawing (Discarded)**: Although it appears simpler using standard text widgets, implementing proper edge routing with box-drawing characters introduces significant complexity. Handling fan-out/fan-in patterns, edge crossings, and dynamic layouts requires solving the same problems Canvas already handles. We'd essentially reimplement Canvas poorly.

**Hybrid Canvas + Paragraph Overlay (Discarded)**: Not needed since Canvas supports text rendering via `Label`. Adding a separate Paragraph layer would complicate coordinate synchronization without providing additional benefit.

**Layout Structure**:
```rust
Layout::vertical([
    Constraint::Length(1),      // Header (DAG name, status)
    Constraint::Fill(1),        // Main content (graph + detail panel)
    Constraint::Length(1),      // Footer (keybindings)
])

// Main content splits horizontally:
Layout::horizontal([
    Constraint::Fill(2),        // Graph canvas (2/3 width)
    Constraint::Fill(1),        // Detail panel (1/3 width)
])
```

---

## Open Questions (Resolved)

### 1. Canvas vs Unicode
**Decision**: Canvas-based rendering. Canvas handles edge routing natively and supports text via `Label`. Unicode box-drawing would reimplement Canvas functionality poorly.

### 2. Layout algorithm
**Decision**: Simplified Sugiyama algorithm with:
- Topological sort for layer assignment
- Barycenter heuristic for crossing reduction
- Fixed node width (based on task name length + padding)
- Configurable layer spacing

### 3. Large DAG navigation
**Decision**: Combination of:
- Viewport panning with arrow keys / h/j/k/l
- "Focus selected" to center on current node
- Overview minimap for very large DAGs (future enhancement)
- Scrollbar widget showing position

### 4. Refresh strategy
**Decision**: Configurable polling interval (default 500ms) with:
- `Runner::get_status()` to fetch current state
- Diff-based rendering (only redraw changed nodes)
- Force refresh with `r` key

### 5. Detail panel position
**Decision**: Right side panel (1/3 width) showing:
- Selected task name and status
- Duration / elapsed time
- Attempt count
- Error message (if failed)
- Task output (scrollable)

---

## Technical Design

### Architecture: Reusable Widgets with Internal State

Following ratatui conventions (`ListState`, `TableState`), widgets are self-contained components that can be composed into different screens. Each widget has a companion state struct that manages its internal state and event handling.

```
apps/orchestrator-playground/src/tui/
├── mod.rs              # TUI module exports
├── event.rs            # Shared Event, Message, Command types
├── layout.rs           # Sugiyama layout algorithm
├── widgets/
│   ├── mod.rs
│   ├── dag_graph.rs    # DagGraph + DagGraphState
│   ├── task_detail.rs  # TaskDetail + TaskDetailState
│   ├── execution_list.rs  # ExecutionList + ExecutionListState (future)
│   └── status_bar.rs   # StatusBar (stateless, just renders)
└── screens/
    ├── mod.rs
    ├── status.rs       # `playground status` screen (composes widgets)
    └── list.rs         # `playground list` screen (future)
```

### Widget Pattern

Each widget follows the `StatefulWidget` pattern with encapsulated event handling:

```rust
// Widget renders data, State manages interaction
pub struct DagGraph<'a> {
    execution: &'a ExecutionGraph,
}

pub struct DagGraphState {
    /// Computed layout (node positions, edges)
    layout: DagLayout,
    /// Currently selected task
    selected_task: Option<Uuid>,
    /// Viewport offset for panning
    viewport: Viewport,
    /// Whether this widget has focus
    focused: bool,
}

impl<'a> DagGraph<'a> {
    pub fn new(execution: &'a ExecutionGraph) -> Self {
        Self { execution }
    }
}

impl StatefulWidget for DagGraph<'_> {
    type State = DagGraphState;

    fn render(self, area: Rect, buf: &mut Buffer, state: &mut Self::State) {
        // Render nodes and edges using Canvas
    }
}

impl DagGraphState {
    /// Handle input events, return Message if state changed
    pub fn handle_event(&mut self, event: &Event) -> Option<Message> {
        match event {
            Event::Key(KeyEvent { code: KeyCode::Char('j'), .. }) => {
                self.select_next_task();
                Some(Message::TaskSelected(self.selected_task))
            }
            // ...
        }
    }

    /// Recompute layout when execution data changes
    pub fn update_layout(&mut self, execution: &ExecutionGraph) {
        self.layout = DagLayout::compute(execution);
    }
}
```

### Screen Composition

Screens compose widgets and route events between them:

```rust
// screens/status.rs
pub struct StatusScreen {
    /// Widget states (owned by screen)
    graph_state: DagGraphState,
    detail_state: TaskDetailState,

    /// Which widget has focus
    focus: Focus,

    /// Auto-refresh configuration
    auto_refresh: bool,
    refresh_interval: Duration,
}

impl StatusScreen {
    pub fn handle_event(&mut self, event: Event) -> Option<Command> {
        // Route to focused widget
        let msg = match self.focus {
            Focus::Graph => self.graph_state.handle_event(&event),
            Focus::Detail => self.detail_state.handle_event(&event),
        };

        // Handle cross-widget messages
        if let Some(Message::TaskSelected(task_id)) = msg {
            self.detail_state.set_task(task_id);
        }

        None
    }

    pub fn render(&mut self, frame: &mut Frame, execution: &ExecutionGraph) {
        let [header, main, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Fill(1),
            Constraint::Length(1),
        ]).areas(frame.area());

        let [graph_area, detail_area] = Layout::horizontal([
            Constraint::Fill(2),
            Constraint::Fill(1),
        ]).areas(main);

        // Render widgets with their states
        frame.render_stateful_widget(DagGraph::new(execution), graph_area, &mut self.graph_state);
        frame.render_stateful_widget(TaskDetail::new(execution), detail_area, &mut self.detail_state);
        frame.render_widget(StatusBar::new(execution), header);
        frame.render_widget(KeybindingsBar::default(), footer);
    }
}
```

### Layout Types

```rust
pub struct DagLayout {
    /// Node positions by task_id
    nodes: HashMap<Uuid, NodePosition>,

    /// Edges as (from_task_id, to_task_id)
    edges: Vec<(Uuid, Uuid)>,

    /// Bounding box of the layout
    bounds: Bounds,
}

pub struct NodePosition {
    /// Center x coordinate
    x: f64,
    /// Center y coordinate
    y: f64,
    /// Layer (vertical position in DAG)
    layer: usize,
    /// Position within layer (horizontal ordering)
    position: usize,
}

pub struct Bounds {
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
}

pub struct Viewport {
    pub offset_x: f64,
    pub offset_y: f64,
    pub scale: f64,  // For future zoom support
}
```

### Status Icons and Colors

| Status | Icon | Color |
|--------|------|-------|
| Pending | ○ | Gray |
| Scheduled | ◎ | Yellow |
| Running | ⧗ | Blue (animated) |
| Completed | ✓ | Green |
| Failed | ✗ | Red |
| TimedOut | ⏱ | Orange |
| Skipped | ⊘ | Gray |
| Cancelled | ⊗ | Gray |
| RetryPending | ↻ | Yellow |

### Keybindings

| Key | Action |
|-----|--------|
| `h` / `←` | Move to previous sibling / pan left |
| `j` / `↓` | Move to child task / pan down |
| `k` / `↑` | Move to parent task / pan up |
| `l` / `→` | Move to next sibling / pan right |
| `Enter` | Toggle detail panel focus |
| `r` | Force refresh |
| `a` | Toggle auto-refresh |
| `f` | Focus/center on selected node |
| `q` | Quit |

---

## Implementation Plan

### Phase 0: Orchestrator Library Prerequisites

Before implementing the TUI, these changes are required in `libs/orchestrator`:

**0.1 Add `depends_on` to TaskState**
- File: `libs/orchestrator/src/state.rs`
- Add `pub depends_on: Vec<Uuid>` field to `TaskState` struct
- Update `TaskState::new()` and any builders
- Add database migration for new column

**0.2 Add `Dag::topological_sort()` method**
- File: `libs/orchestrator/src/dag.rs`
- Implement Kahn's algorithm or DFS-based topological sort
- Returns `Vec<&TaskDefinition>` in dependency order (parents first)

**0.3 Update execution initialization with ContextV7**
- File: `libs/orchestrator/src/orchestration/initialization.rs`
- Use `uuid::ContextV7` for monotonic UUID generation
- Generate TaskState UUIDs in topological order
- Populate `depends_on` by mapping `TaskDefinition.depends_on` (TaskId) to TaskState UUIDs

**0.4 Add `ExecutionGraph` query**
- File: `libs/orchestrator/src/scheduler/queries.rs`
- Add `ExecutionGraph` struct combining `DagExecution` + `Vec<TaskState>`
- Add `Scheduler::get_execution_graph()` method
- Since `TaskState` now has `depends_on`, no join with DAG registry needed

**0.5 Update storage backend**
- Add `depends_on` to SQL schema and queries
- Update `PostgresBackend` and `InMemoryBackend` implementations

### Phase 1: TUI Infrastructure

**1.1 Project setup**
- Add `ratatui`, `crossterm` dependencies to `apps/orchestrator-playground`
- Create `src/tui/mod.rs` module structure
- Set up `widgets/` and `screens/` directories

**1.2 Event system**
- Create `src/tui/event.rs` with `Event`, `Message`, `Command` enums
- Implement `EventQueue` with `BinaryHeap` priority queue
- Set up crossterm event polling in dedicated thread

**1.3 Basic app shell**
- Create terminal setup/teardown (alternate screen, raw mode)
- Implement main event loop (render → poll → handle → update)
- Add `q` quit handler

### Phase 2: Widget Foundation

**2.1 StatusBar widget (stateless)**
- Header: DAG name, version, overall status, elapsed time
- Footer: Keybinding hints

**2.2 DagGraph widget + DagGraphState**
- Implement `StatefulWidget` trait
- Basic Canvas rendering (placeholder rectangles for nodes)
- `DagGraphState` with `selected_task`, `focused` fields
- Event handling: navigation stub (h/j/k/l)

**2.3 TaskDetail widget + TaskDetailState**
- Implement `StatefulWidget` trait
- Render task name, status, duration, attempts
- `TaskDetailState` with `task_id`, `scroll` fields

### Phase 3: Sugiyama Layout Algorithm

**3.1 Layer assignment**
- Topological sort to assign layers (use order from `ExecutionGraph.tasks`)
- Store layer index in `NodePosition`

**3.2 Crossing reduction**
- Implement barycenter heuristic
- Reorder nodes within each layer to minimize edge crossings

**3.3 Coordinate assignment**
- Calculate x/y positions based on layer and position
- Compute bounding box for viewport

**3.4 Edge routing**
- Draw straight lines between node centers
- Handle vertical edges (same x-coordinate)

### Phase 4: Canvas Rendering

**4.1 Node rendering**
- Draw rectangles for task nodes using Canvas
- Add status icons (✓, ✗, ⧗, ○) using `Label`
- Apply status colors (Green=completed, Red=failed, Blue=running, Gray=pending)

**4.2 Edge rendering**
- Draw dependency lines using Canvas `Line` shape
- Color edges based on source task status

**4.3 Selection highlight**
- Highlight selected node with different border/color
- Draw focus indicator

### Phase 5: Navigation & Interaction

**5.1 Graph navigation**
- `j`/`↓`: Move to child task (follow dependency)
- `k`/`↑`: Move to parent task
- `h`/`←`: Move to previous sibling (same layer)
- `l`/`→`: Move to next sibling (same layer)

**5.2 Focus management**
- `Tab`: Switch focus between graph and detail panel
- `Enter`: Toggle detail panel expansion
- `f`: Center viewport on selected node

**5.3 Detail panel scroll**
- Scroll task output/error with `j`/`k` when detail panel focused
- Show scrollbar for long content

### Phase 6: Real-time Updates

**6.1 Data fetching**
- Integrate with `Runner::get_execution_graph()`
- Implement polling with configurable interval (default 500ms)

**6.2 Auto-refresh**
- `a`: Toggle auto-refresh on/off
- `r`: Force manual refresh
- Show refresh indicator in status bar

**6.3 Diff-based updates**
- Compare previous and current `ExecutionGraph`
- Only recompute layout if task dependencies changed
- Update node colors/icons without full re-render

### Phase 7: Large DAG Support

**7.1 Viewport panning**
- Pan with arrow keys when graph exceeds screen
- Clamp viewport to graph bounds

**7.2 Scrollbar widget**
- Show vertical/horizontal scrollbars for large DAGs
- Update scrollbar position based on viewport

**7.3 Testing**
- Create test DAGs with 20+ tasks
- Verify layout algorithm handles fan-out/fan-in patterns
- Test edge crossing minimization

### Phase 8: Polish & Fallback

**8.1 Visual polish**
- Animated spinner for running tasks
- Smooth transitions for status changes
- Consistent color theme

**8.2 Non-interactive mode**
- `--no-ui` flag for JSON output
- `--no-ui --format yaml` for YAML output
- Include full `ExecutionGraph` in output

**8.3 Error handling**
- Display connection errors in TUI
- Graceful degradation if execution not found
- Toast messages for transient errors

---

## References

- [ratatui documentation](https://ratatui.rs/)
- [Sugiyama-style graph drawing](https://en.wikipedia.org/wiki/Layered_graph_drawing)
- [Box-drawing characters](https://en.wikipedia.org/wiki/Box-drawing_character)
- [d3-dag - JavaScript DAG layout library](https://github.com/erikbrinkman/d3-dag)
- [The Sugiyama Method - Layered Graph Drawing](https://blog.disy.net/sugiyama-method/)
