import { useEffect, useMemo, useRef, useState } from 'react';

const MAX_LOG_LINES = 2000;

export default function App() {
  const [transport, setTransport] = useState('netty');
  const [host, setHost] = useState('127.0.0.1');
  const [port, setPort] = useState('19090');
  const [tls, setTls] = useState(false);
  const [mtls, setMtls] = useState(false);
  const [message, setMessage] = useState('hello');
  const [logs, setLogs] = useState([]);
  const [autoScroll, setAutoScroll] = useState(true);
  const [logFilter, setLogFilter] = useState('');
  const [isConnected, setIsConnected] = useState(false);
  const [isBusy, setIsBusy] = useState(false);

  const eventSourceRef = useRef(null);
  const logPanelRef = useRef(null);

  const appendLog = (text, level = 'INFO') => {
    const line = {
      id: `${Date.now()}-${Math.random().toString(16).slice(2)}`,
      level,
      text,
      at: new Date().toLocaleTimeString()
    };

    setLogs((prev) => {
      const next = [...prev, line];
      if (next.length > MAX_LOG_LINES) {
        return next.slice(next.length - MAX_LOG_LINES);
      }
      return next;
    });
  };

  const closeSse = () => {
    if (eventSourceRef.current) {
      eventSourceRef.current.close();
      eventSourceRef.current = null;
    }
  };

  const openSse = () => {
    closeSse();
    const query = new URLSearchParams({ transport, host, port, tls: String(tls), mtls: String(mtls) });
    const es = new EventSource(`/api/logs/stream?${query.toString()}`);

    es.onopen = () => appendLog('SSE stream opened', 'INFO');

    es.onmessage = (event) => {
      const raw = event.data;
      try {
        const payload = JSON.parse(raw);
        appendLog(payload.message || raw, payload.level || 'INFO');
      } catch {
        appendLog(raw, 'INFO');
      }
    };

    es.onerror = () => {
      appendLog('SSE stream error/disconnected', 'ERROR');
    };

    eventSourceRef.current = es;
  };

  const callApi = async (path, body) => {
    const res = await fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });

    if (!res.ok) {
      const text = await res.text();
      throw new Error(`${res.status} ${res.statusText}: ${text}`);
    }

    const contentType = res.headers.get('content-type') || '';
    if (contentType.includes('application/json')) {
      return res.json();
    }
    return res.text();
  };

  const handleConnect = async () => {
    setIsBusy(true);
    try {
      await callApi('/api/socket/connect', { transport, host, port: Number(port), tls, mtls });
      setIsConnected(true);
      appendLog(`Connected to ${transport} ${host}:${port} (tls=${tls}, mtls=${mtls})`, 'INFO');
      openSse();
    } catch (err) {
      appendLog(`Connect failed: ${err.message}`, 'ERROR');
    } finally {
      setIsBusy(false);
    }
  };

  const handleDisconnect = async () => {
    setIsBusy(true);
    try {
      await callApi('/api/socket/disconnect', { transport });
      appendLog('Disconnected', 'INFO');
    } catch (err) {
      appendLog(`Disconnect failed: ${err.message}`, 'ERROR');
    } finally {
      setIsConnected(false);
      closeSse();
      setIsBusy(false);
    }
  };

  const handleSend = async () => {
    if (!message.trim()) {
      appendLog('Message is empty', 'WARN');
      return;
    }

    setIsBusy(true);
    try {
      const res = await callApi('/api/socket/send', { message });
      const responseText = typeof res === 'string' ? res : JSON.stringify(res);
      appendLog(`SEND: ${message}`, 'INFO');
      appendLog(`RECV: ${responseText}`, 'INFO');
    } catch (err) {
      appendLog(`Send failed: ${err.message}`, 'ERROR');
    } finally {
      setIsBusy(false);
    }
  };

  useEffect(() => {
    if (!autoScroll || !logPanelRef.current) return;
    logPanelRef.current.scrollTop = logPanelRef.current.scrollHeight;
  }, [logs, autoScroll]);

  useEffect(() => {
    return () => closeSse();
  }, []);

  const filteredLogs = useMemo(() => {
    const q = logFilter.trim().toLowerCase();
    if (!q) return logs;
    return logs.filter((l) => `${l.level} ${l.text}`.toLowerCase().includes(q));
  }, [logs, logFilter]);

  return (
    <div style={styles.page}>
      <style>{css}</style>
      <header style={styles.header}>
        <h1 style={styles.title}>AsyncNet Socket Test UI</h1>
        <div style={{ color: isConnected ? '#22c55e' : '#ef4444', fontWeight: 600 }}>
          {isConnected ? 'CONNECTED' : 'DISCONNECTED'}
        </div>
      </header>

      <main style={styles.layout}>
        <section style={styles.panel}>
          <h2 style={styles.panelTitle}>Connection</h2>

          <label className="field-label">transport</label>
          <select value={transport} onChange={(e) => setTransport(e.target.value)} className="input">
            <option value="netty">netty</option>
            <option value="mina">mina</option>
          </select>

          <label className="field-label">host</label>
          <input value={host} onChange={(e) => setHost(e.target.value)} className="input" />

          <label className="field-label">port</label>
          <input value={port} onChange={(e) => setPort(e.target.value)} className="input" />

          <label className="checkbox-row">
            <input type="checkbox" checked={tls} onChange={(e) => setTls(e.target.checked)} /> TLS ON
          </label>

          <label className="checkbox-row">
            <input
              type="checkbox"
              checked={mtls}
              onChange={(e) => {
                const value = e.target.checked;
                setMtls(value);
                if (value) setTls(true);
              }}
            />
            mTLS ON
          </label>

          <div className="button-row">
            <button onClick={handleConnect} disabled={isBusy || isConnected} className="btn btn-primary">
              connect
            </button>
            <button onClick={handleDisconnect} disabled={isBusy || !isConnected} className="btn btn-danger">
              disconnect
            </button>
          </div>
        </section>

        <section style={styles.panel}>
          <h2 style={styles.panelTitle}>Message</h2>
          <textarea
            value={message}
            onChange={(e) => setMessage(e.target.value)}
            rows={16}
            className="textarea"
            placeholder="Type payload"
          />
          <button onClick={handleSend} disabled={isBusy || !isConnected} className="btn btn-primary">
            send
          </button>
        </section>

        <section style={styles.panel}>
          <h2 style={styles.panelTitle}>Logs</h2>

          <label className="field-label">filter</label>
          <input
            value={logFilter}
            onChange={(e) => setLogFilter(e.target.value)}
            className="input"
            placeholder="level/message contains..."
          />

          <label className="checkbox-row">
            <input type="checkbox" checked={autoScroll} onChange={(e) => setAutoScroll(e.target.checked)} />
            auto scroll
          </label>

          <div ref={logPanelRef} className="log-panel">
            {filteredLogs.map((line) => (
              <div key={line.id} className={`log-line log-${line.level.toLowerCase()}`}>
                [{line.at}] [{line.level}] {line.text}
              </div>
            ))}
          </div>

          <div style={{ marginTop: 8, fontSize: 12, color: '#9ca3af' }}>
            showing {filteredLogs.length}/{logs.length} lines (max {MAX_LOG_LINES})
          </div>
        </section>
      </main>
    </div>
  );
}

const styles = {
  page: {
    minHeight: '100vh',
    background: '#0f172a',
    color: '#e5e7eb',
    padding: '16px',
    fontFamily: 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace'
  },
  header: {
    display: 'flex',
    justifyContent: 'space-between',
    alignItems: 'center',
    marginBottom: '12px'
  },
  title: {
    margin: 0,
    fontSize: '18px'
  },
  layout: {
    display: 'grid',
    gridTemplateColumns: '280px 1fr 1.2fr',
    gap: '12px'
  },
  panel: {
    border: '1px solid #334155',
    borderRadius: '8px',
    padding: '12px',
    background: '#111827',
    minHeight: '420px'
  },
  panelTitle: {
    marginTop: 0,
    marginBottom: '12px',
    fontSize: '14px',
    color: '#93c5fd'
  }
};

const css = `
  * { box-sizing: border-box; }
  .field-label { display: block; margin: 8px 0 4px; font-size: 12px; color: #9ca3af; }
  .input, .textarea {
    width: 100%;
    background: #0b1220;
    color: #e5e7eb;
    border: 1px solid #334155;
    border-radius: 6px;
    padding: 8px;
    outline: none;
  }
  .input:focus, .textarea:focus { border-color: #60a5fa; }
  .checkbox-row { display: flex; align-items: center; gap: 8px; margin: 10px 0; font-size: 13px; }
  .button-row { display: flex; gap: 8px; margin-top: 10px; }
  .btn {
    border: 1px solid #475569;
    border-radius: 6px;
    color: #f8fafc;
    background: #1f2937;
    padding: 8px 10px;
    cursor: pointer;
  }
  .btn:disabled { opacity: 0.5; cursor: not-allowed; }
  .btn-primary { background: #1d4ed8; border-color: #1d4ed8; }
  .btn-danger { background: #991b1b; border-color: #991b1b; }
  .log-panel {
    margin-top: 8px;
    height: 320px;
    overflow: auto;
    border: 1px solid #334155;
    border-radius: 6px;
    background: #020617;
    padding: 8px;
    font-size: 12px;
    line-height: 1.4;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .log-line { margin-bottom: 4px; }
  .log-error { color: #fca5a5; }
  .log-warn { color: #fde68a; }
  .log-info { color: #cbd5e1; }

  @media (max-width: 1080px) {
    main { grid-template-columns: 1fr !important; }
    .log-panel { height: 240px; }
  }
`;
