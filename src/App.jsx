import { useEffect, useMemo, useReducer } from "react";

const DEFAULT_SETTINGS = {
  clients: 3,
  subscribers: 4,
  burstPerTick: 2,
  maxLatencyTick: 4,
  processingTick: 1,
  lossRate: 0.12,
};

const RR_NODE_POSITIONS = {
  c1: { x: 12, y: 20 },
  c2: { x: 12, y: 50 },
  c3: { x: 12, y: 80 },
  c4: { x: 12, y: 35 },
  c5: { x: 12, y: 65 },
  srv: { x: 52, y: 50 },
};

const PS_NODE_POSITIONS = {
  pub: { x: 10, y: 50 },
  broker: { x: 52, y: 50 },
  s1: { x: 90, y: 18 },
  s2: { x: 90, y: 34 },
  s3: { x: 90, y: 50 },
  s4: { x: 90, y: 66 },
  s5: { x: 90, y: 82 },
};

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

function pickRandom(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function randInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function pushLog(logs, line, tick) {
  const next = [`[t${tick}] ${line}`, ...logs];
  return next.slice(0, 120);
}

function pushTransmission(state, tx) {
  state.transmissions.push(tx);
}

function getRrClients(count) {
  const maxClients = clamp(count, 2, 5);
  const ids = [];
  for (let i = 1; i <= maxClients; i += 1) {
    ids.push(`c${i}`);
  }
  return ids;
}

function getPsSubscribers(count) {
  const maxSubscribers = clamp(count, 2, 5);
  const ids = [];
  for (let i = 1; i <= maxSubscribers; i += 1) {
    ids.push(`s${i}`);
  }
  return ids;
}

function newState() {
  return {
    tick: 0,
    running: false,
    settings: { ...DEFAULT_SETTINGS },
    nextFlowId: 1,
    nextTxId: 1,
    scheduled: [],
    transmissions: [],
    rrLogs: ["[t0] Simulator siap. Klik Mulai atau Langkah Tunggal."],
    psLogs: ["[t0] Simulator siap. Klik Mulai atau Langkah Tunggal."],
    rrMetrics: {
      started: 0,
      completed: 0,
      failed: 0,
      requestDropped: 0,
      responseDropped: 0,
      totalLatency: 0,
    },
    psMetrics: {
      published: 0,
      delivered: 0,
      dropped: 0,
      totalLatency: 0,
    },
  };
}

function scheduleEvent(state, event) {
  state.scheduled.push(event);
}

function startRequestResponseFlow(state, tick) {
  const flowId = state.nextFlowId;
  state.nextFlowId += 1;

  const clients = getRrClients(state.settings.clients);
  const client = pickRandom(clients);
  const latency = randInt(1, state.settings.maxLatencyTick);
  const dropped = Math.random() < state.settings.lossRate;

  state.rrMetrics.started += 1;
  state.rrLogs = pushLog(
    state.rrLogs,
    `RR start ${flowId}: ${client} -> srv`,
    tick,
  );

  pushTransmission(state, {
    id: `tx-${state.nextTxId++}`,
    model: "rr",
    from: client,
    to: "srv",
    startTick: tick,
    endTick: tick + latency,
    kind: "request",
    dropped,
  });

  scheduleEvent(state, {
    atTick: tick + latency,
    type: "rrRequestArrive",
    flowId,
    client,
    startTick: tick,
    dropped,
  });
}

function startPublishSubscribeFlow(state, tick) {
  const flowId = state.nextFlowId;
  state.nextFlowId += 1;

  const latency = randInt(1, state.settings.maxLatencyTick);
  const droppedToBroker = Math.random() < state.settings.lossRate;

  state.psMetrics.published += 1;
  state.psLogs = pushLog(
    state.psLogs,
    `PS publish ${flowId}: pub -> broker`,
    tick,
  );

  pushTransmission(state, {
    id: `tx-${state.nextTxId++}`,
    model: "ps",
    from: "pub",
    to: "broker",
    startTick: tick,
    endTick: tick + latency,
    kind: "publish",
    dropped: droppedToBroker,
  });

  scheduleEvent(state, {
    atTick: tick + latency,
    type: "psArriveBroker",
    flowId,
    startTick: tick,
    dropped: droppedToBroker,
  });
}

function handleScheduledEvent(state, event) {
  const tick = state.tick;
  const { processingTick, maxLatencyTick, lossRate } = state.settings;

  if (event.type === "rrRequestArrive") {
    if (event.dropped) {
      state.rrMetrics.failed += 1;
      state.rrMetrics.requestDropped += 1;
      state.rrLogs = pushLog(
        state.rrLogs,
        `RR fail ${event.flowId}: request drop sebelum server`,
        tick,
      );
      return;
    }

    state.rrLogs = pushLog(
      state.rrLogs,
      `RR proc ${event.flowId}: server memproses request`,
      tick,
    );

    scheduleEvent(state, {
      atTick: tick + processingTick,
      type: "rrSendResponse",
      flowId: event.flowId,
      client: event.client,
      startTick: event.startTick,
    });
    return;
  }

  if (event.type === "rrSendResponse") {
    const latency = randInt(1, maxLatencyTick);
    const dropped = Math.random() < lossRate;

    pushTransmission(state, {
      id: `tx-${state.nextTxId++}`,
      model: "rr",
      from: "srv",
      to: event.client,
      startTick: tick,
      endTick: tick + latency,
      kind: "response",
      dropped,
    });

    scheduleEvent(state, {
      atTick: tick + latency,
      type: "rrResponseArrive",
      flowId: event.flowId,
      startTick: event.startTick,
      dropped,
    });
    return;
  }

  if (event.type === "rrResponseArrive") {
    if (event.dropped) {
      state.rrMetrics.failed += 1;
      state.rrMetrics.responseDropped += 1;
      state.rrLogs = pushLog(
        state.rrLogs,
        `RR fail ${event.flowId}: response hilang di jaringan`,
        tick,
      );
      return;
    }

    const latency = tick - event.startTick;
    state.rrMetrics.completed += 1;
    state.rrMetrics.totalLatency += latency;
    state.rrLogs = pushLog(
      state.rrLogs,
      `RR done ${event.flowId}: round-trip ${latency} tick`,
      tick,
    );
    return;
  }

  if (event.type === "psArriveBroker") {
    if (event.dropped) {
      const subscribers = getPsSubscribers(state.settings.subscribers).length;
      state.psMetrics.dropped += subscribers;
      state.psLogs = pushLog(
        state.psLogs,
        `PS fail ${event.flowId}: publish drop sebelum broker`,
        tick,
      );
      return;
    }

    state.psLogs = pushLog(
      state.psLogs,
      `PS fanout ${event.flowId}: broker kirim ke subscriber`,
      tick,
    );

    const subscribers = getPsSubscribers(state.settings.subscribers);
    subscribers.forEach((subscriber) => {
      scheduleEvent(state, {
        atTick: tick + processingTick,
        type: "psSendSubscriber",
        flowId: event.flowId,
        subscriber,
        startTick: event.startTick,
      });
    });
    return;
  }

  if (event.type === "psSendSubscriber") {
    const latency = randInt(1, maxLatencyTick);
    const dropped = Math.random() < lossRate;

    pushTransmission(state, {
      id: `tx-${state.nextTxId++}`,
      model: "ps",
      from: "broker",
      to: event.subscriber,
      startTick: tick,
      endTick: tick + latency,
      kind: "deliver",
      dropped,
    });

    scheduleEvent(state, {
      atTick: tick + latency,
      type: "psArriveSubscriber",
      flowId: event.flowId,
      startTick: event.startTick,
      dropped,
    });
    return;
  }

  if (event.type === "psArriveSubscriber") {
    if (event.dropped) {
      state.psMetrics.dropped += 1;
      state.psLogs = pushLog(
        state.psLogs,
        `PS drop ${event.flowId}: pesan tidak sampai subscriber`,
        tick,
      );
      return;
    }

    const latency = tick - event.startTick;
    state.psMetrics.delivered += 1;
    state.psMetrics.totalLatency += latency;
    state.psLogs = pushLog(
      state.psLogs,
      `PS done ${event.flowId}: terkirim dalam ${latency} tick`,
      tick,
    );
  }
}

function runTick(prev, burstCount) {
  const state = {
    ...prev,
    tick: prev.tick + 1,
    rrMetrics: { ...prev.rrMetrics },
    psMetrics: { ...prev.psMetrics },
    scheduled: [...prev.scheduled],
    transmissions: [...prev.transmissions],
  };

  const pendingEvents = [];
  const nowEvents = [];
  state.scheduled.forEach((event) => {
    if (event.atTick <= state.tick) {
      nowEvents.push(event);
    } else {
      pendingEvents.push(event);
    }
  });
  state.scheduled = pendingEvents;

  nowEvents.forEach((event) => handleScheduledEvent(state, event));

  for (let i = 0; i < burstCount; i += 1) {
    startRequestResponseFlow(state, state.tick);
    startPublishSubscribeFlow(state, state.tick);
  }

  state.transmissions = state.transmissions.filter(
    (tx) => tx.endTick >= state.tick - 3,
  );

  return state;
}

function reducer(state, action) {
  if (action.type === "toggle") {
    return { ...state, running: !state.running };
  }

  if (action.type === "reset") {
    return newState();
  }

  if (action.type === "tick") {
    const burst = clamp(state.settings.burstPerTick, 1, 5);
    return runTick(state, burst);
  }

  if (action.type === "singleStep") {
    const next = runTick({ ...state, running: false }, 1);
    next.running = false;
    return next;
  }

  if (action.type === "updateSetting") {
    return {
      ...state,
      settings: {
        ...state.settings,
        [action.key]: action.value,
      },
    };
  }

  return state;
}

function Node({ x, y, label, kind }) {
  return (
    <g>
      <circle cx={`${x}%`} cy={`${y}%`} r="5" className={`node node-${kind}`} />
      <text
        x={`${x}%`}
        y={`${y + 10}%`}
        textAnchor="middle"
        className="node-label"
      >
        {label}
      </text>
    </g>
  );
}

function TransmissionDots({ tick, transmissions, positions }) {
  return (
    <>
      {transmissions.map((tx) => {
        const from = positions[tx.from];
        const to = positions[tx.to];
        if (!from || !to) return null;

        const total = Math.max(1, tx.endTick - tx.startTick);
        const progress = clamp((tick - tx.startTick) / total, 0, 1);
        const x = from.x + (to.x - from.x) * progress;
        const y = from.y + (to.y - from.y) * progress;
        const active = tick >= tx.startTick && tick <= tx.endTick;

        return (
          <g key={tx.id} className={active ? "tx-active" : "tx-done"}>
            <circle
              cx={`${x}%`}
              cy={`${y}%`}
              r="2.2"
              className={`tx-dot ${tx.kind} ${tx.dropped ? "drop" : "ok"}`}
            />
          </g>
        );
      })}
    </>
  );
}

function CommPanel({
  title,
  subtitle,
  nodes,
  links,
  positions,
  transmissions,
  tick,
}) {
  return (
    <section className="panel graph-panel">
      <header className="panel-header">
        <h3>{title}</h3>
        <p>{subtitle}</p>
      </header>
      <svg viewBox="0 0 100 100" className="network-canvas" role="img">
        {links.map((link) => (
          <line
            key={`${link.from}-${link.to}`}
            x1={`${positions[link.from]?.x ?? 0}%`}
            y1={`${positions[link.from]?.y ?? 0}%`}
            x2={`${positions[link.to]?.x ?? 0}%`}
            y2={`${positions[link.to]?.y ?? 0}%`}
            className={`link ${link.kind}`}
          />
        ))}

        <TransmissionDots
          tick={tick}
          transmissions={transmissions}
          positions={positions}
        />

        {nodes.map((node) => (
          <Node
            key={node.id}
            x={positions[node.id].x}
            y={positions[node.id].y}
            label={node.label}
            kind={node.kind}
          />
        ))}
      </svg>
    </section>
  );
}

function ControlField({ label, valueLabel, children }) {
  return (
    <label className="control-field">
      <span>{label}</span>
      <strong>{valueLabel}</strong>
      {children}
    </label>
  );
}

function metricCard(label, value, helper) {
  return (
    <article className="metric-card" key={label}>
      <p>{label}</p>
      <strong>{value}</strong>
      <small>{helper}</small>
    </article>
  );
}

export default function App() {
  const [state, dispatch] = useReducer(reducer, undefined, newState);

  useEffect(() => {
    if (!state.running) return undefined;

    const interval = setInterval(() => {
      dispatch({ type: "tick" });
    }, 700);

    return () => clearInterval(interval);
  }, [state.running]);

  const rrLinks = useMemo(() => {
    const clients = getRrClients(state.settings.clients);
    return clients.map((id) => ({ from: id, to: "srv", kind: "rr" }));
  }, [state.settings.clients]);

  const psLinks = useMemo(() => {
    const subscribers = getPsSubscribers(state.settings.subscribers);
    return [
      { from: "pub", to: "broker", kind: "ps" },
      ...subscribers.map((id) => ({ from: "broker", to: id, kind: "ps" })),
    ];
  }, [state.settings.subscribers]);

  const rrNodes = useMemo(() => {
    const clients = getRrClients(state.settings.clients).map((id, idx) => ({
      id,
      label: `Client ${idx + 1}`,
      kind: "client",
    }));
    return [...clients, { id: "srv", label: "Server", kind: "server" }];
  }, [state.settings.clients]);

  const psNodes = useMemo(() => {
    const subscribers = getPsSubscribers(state.settings.subscribers).map(
      (id, idx) => ({
        id,
        label: `Sub ${idx + 1}`,
        kind: "subscriber",
      }),
    );
    return [
      { id: "pub", label: "Publisher", kind: "publisher" },
      { id: "broker", label: "Broker", kind: "broker" },
      ...subscribers,
    ];
  }, [state.settings.subscribers]);

  const rrAvgLatency =
    state.rrMetrics.completed > 0
      ? (state.rrMetrics.totalLatency / state.rrMetrics.completed).toFixed(2)
      : "0.00";
  const psAvgLatency =
    state.psMetrics.delivered > 0
      ? (state.psMetrics.totalLatency / state.psMetrics.delivered).toFixed(2)
      : "0.00";

  const rrThroughput = (
    state.rrMetrics.completed / Math.max(1, state.tick)
  ).toFixed(2);
  const psThroughput = (
    state.psMetrics.delivered / Math.max(1, state.tick)
  ).toFixed(2);

  const rrSuccessRate =
    state.rrMetrics.started > 0
      ? ((state.rrMetrics.completed / state.rrMetrics.started) * 100).toFixed(1)
      : "0.0";

  const psPotential =
    state.psMetrics.published *
    getPsSubscribers(state.settings.subscribers).length;
  const psSuccessRate =
    psPotential > 0
      ? ((state.psMetrics.delivered / psPotential) * 100).toFixed(1)
      : "0.0";

  const rrTransmissions = state.transmissions.filter((tx) => tx.model === "rr");
  const psTransmissions = state.transmissions.filter((tx) => tx.model === "ps");

  return (
    <main className="app-shell">
      <header className="hero">
        <div>
          <p className="kicker">TUGAS SISTEM TERDISTRIBUSI</p>
          <h1>Simulator Interaktif Model Komunikasi</h1>
          <p>
            Membandingkan Request-Response vs Publish-Subscribe pada skenario
            smart city alerting: satu pusat komando menerima request warga,
            sekaligus menyiarkan notifikasi ke banyak perangkat.
          </p>
        </div>
        <div className="hero-stats">
          <span>Tick: {state.tick}</span>
          <span>Status: {state.running ? "Berjalan" : "Berhenti"}</span>
        </div>
      </header>

      <section className="panel controls">
        <div className="controls-grid">
          <ControlField
            label="Client RR"
            valueLabel={`${state.settings.clients} node`}
          >
            <input
              type="range"
              min="2"
              max="5"
              value={state.settings.clients}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "clients",
                  value: Number(event.target.value),
                })
              }
            />
          </ControlField>

          <ControlField
            label="Subscriber PS"
            valueLabel={`${state.settings.subscribers} node`}
          >
            <input
              type="range"
              min="2"
              max="5"
              value={state.settings.subscribers}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "subscribers",
                  value: Number(event.target.value),
                })
              }
            />
          </ControlField>

          <ControlField
            label="Traffic per Tick"
            valueLabel={`${state.settings.burstPerTick} flow/model`}
          >
            <input
              type="range"
              min="1"
              max="5"
              value={state.settings.burstPerTick}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "burstPerTick",
                  value: Number(event.target.value),
                })
              }
            />
          </ControlField>

          <ControlField
            label="Maks Latensi"
            valueLabel={`${state.settings.maxLatencyTick} tick`}
          >
            <input
              type="range"
              min="1"
              max="6"
              value={state.settings.maxLatencyTick}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "maxLatencyTick",
                  value: Number(event.target.value),
                })
              }
            />
          </ControlField>

          <ControlField
            label="Waktu Proses Node"
            valueLabel={`${state.settings.processingTick} tick`}
          >
            <input
              type="range"
              min="1"
              max="3"
              value={state.settings.processingTick}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "processingTick",
                  value: Number(event.target.value),
                })
              }
            />
          </ControlField>

          <ControlField
            label="Probabilitas Loss"
            valueLabel={`${Math.round(state.settings.lossRate * 100)}%`}
          >
            <input
              type="range"
              min="0"
              max="40"
              value={Math.round(state.settings.lossRate * 100)}
              onChange={(event) =>
                dispatch({
                  type: "updateSetting",
                  key: "lossRate",
                  value: Number(event.target.value) / 100,
                })
              }
            />
          </ControlField>
        </div>

        <div className="buttons-row">
          <button onClick={() => dispatch({ type: "toggle" })}>
            {state.running ? "Pause" : "Mulai Auto"}
          </button>
          <button onClick={() => dispatch({ type: "singleStep" })}>
            Langkah Tunggal
          </button>
          <button className="ghost" onClick={() => dispatch({ type: "reset" })}>
            Reset
          </button>
        </div>
      </section>

      <section className="visual-grid">
        <CommPanel
          title="Model 1: Request-Response"
          subtitle="Client mengirim request ke server lalu menunggu response (sinkron)."
          nodes={rrNodes}
          links={rrLinks}
          positions={RR_NODE_POSITIONS}
          transmissions={rrTransmissions}
          tick={state.tick}
        />

        <CommPanel
          title="Model 2: Publish-Subscribe"
          subtitle="Publisher kirim ke broker, broker fan-out ke banyak subscriber (asinkron)."
          nodes={psNodes}
          links={psLinks}
          positions={PS_NODE_POSITIONS}
          transmissions={psTransmissions}
          tick={state.tick}
        />
      </section>

      <section className="panel metrics">
        <header className="panel-header">
          <h3>Mekanisme Perbandingan Kinerja</h3>
          <p>
            Metrik dihitung real-time dari urutan event di atas. Gunakan slider
            loss/latensi untuk melihat trade-off tiap model.
          </p>
        </header>

        <div className="metrics-grid">
          {metricCard(
            "RR Throughput",
            `${rrThroughput} flow/tick`,
            "completed / tick",
          )}
          {metricCard(
            "PS Throughput",
            `${psThroughput} msg/tick`,
            "delivered / tick",
          )}
          {metricCard(
            "RR Avg Latency",
            `${rrAvgLatency} tick`,
            "round-trip rata-rata",
          )}
          {metricCard(
            "PS Avg Latency",
            `${psAvgLatency} tick`,
            "publish ke subscriber",
          )}
          {metricCard(
            "RR Success Rate",
            `${rrSuccessRate}%`,
            "completed / started",
          )}
          {metricCard(
            "PS Success Rate",
            `${psSuccessRate}%`,
            "delivered / potential",
          )}
        </div>

        <div className="comparison-table-wrap">
          <table>
            <thead>
              <tr>
                <th>Indikator</th>
                <th>Request-Response</th>
                <th>Publish-Subscribe</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>Unit komunikasi</td>
                <td>1 flow request-response</td>
                <td>1 publish {"->"} multi delivery</td>
              </tr>
              <tr>
                <td>Total mulai</td>
                <td>{state.rrMetrics.started}</td>
                <td>{state.psMetrics.published}</td>
              </tr>
              <tr>
                <td>Total sukses</td>
                <td>{state.rrMetrics.completed}</td>
                <td>{state.psMetrics.delivered}</td>
              </tr>
              <tr>
                <td>Total gagal</td>
                <td>{state.rrMetrics.failed}</td>
                <td>{state.psMetrics.dropped}</td>
              </tr>
              <tr>
                <td>Kegagalan request awal</td>
                <td>{state.rrMetrics.requestDropped}</td>
                <td>-</td>
              </tr>
              <tr>
                <td>Kegagalan response/fanout</td>
                <td>{state.rrMetrics.responseDropped}</td>
                <td>{state.psMetrics.dropped}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <section className="panel log-grid">
        <article>
          <h3>Urutan Pesan RR</h3>
          <ol>
            {state.rrLogs.map((line, idx) => (
              <li key={`rr-${idx}`}>{line}</li>
            ))}
          </ol>
        </article>

        <article>
          <h3>Urutan Pesan PS</h3>
          <ol>
            {state.psLogs.map((line, idx) => (
              <li key={`ps-${idx}`}>{line}</li>
            ))}
          </ol>
        </article>
      </section>
    </main>
  );
}
