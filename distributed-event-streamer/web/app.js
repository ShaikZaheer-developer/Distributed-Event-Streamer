// Global variables
let socket = null;
let reconnectTimer = null;
let chart = null;
const maxConsoleLines = 50;
const chartHistoryLength = 30; // 30 seconds of history

// Chart data histories
let chartLabels = Array(chartHistoryLength).fill('');
let telemetryData = Array(chartHistoryLength).fill(0);
let transactionData = Array(chartHistoryLength).fill(0);
let anomalyData = Array(chartHistoryLength).fill(0);

// App State Cache
let lastMetrics = {
    total_processed: 0,
    total_telemetry: 0,
    total_transaction: 0,
    total_anomalies: 0,
    throughput: 0,
    avg_latency_ms: 0
};

// Event Schema Definitions for Governance Registry
const schemas = {
    telemetry: {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "AetherTelemetryEvent",
        "description": "IoT sensor telemetry packet streamed for real-time edge processing",
        "type": "object",
        "properties": {
            "event_id": { "type": "string", "format": "uuid", "description": "Unique event identification hash" },
            "timestamp": { "type": "string", "format": "date-time", "description": "UTC transaction execution time" },
            "type": { "type": "string", "enum": ["telemetry"], "description": "Event categorization code" },
            "sequence_id": { "type": "integer", "minimum": 1, "description": "Sequential packet counter per device" },
            "checksum": { "type": "string", "description": "SHA-256 integrity signature verification hash" },
            "device_id": { "type": "string", "description": "Source physical sensor node address" },
            "temperature": { "type": "number", "minimum": -40.0, "maximum": 120.0, "description": "Core heat index reading in °C" },
            "humidity": { "type": "number", "minimum": 0.0, "maximum": 100.0, "description": "Relative atmospheric humidity percentage" }
        },
        "required": ["event_id", "timestamp", "type", "sequence_id", "checksum", "device_id", "temperature", "humidity"]
    },
    transaction: {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "AetherFintechTransactionEvent",
        "description": "High-throughput fintech merchant transaction payload ledger event",
        "type": "object",
        "properties": {
            "event_id": { "type": "string", "format": "uuid" },
            "timestamp": { "type": "string", "format": "date-time" },
            "type": { "type": "string", "enum": ["transaction"] },
            "sequence_id": { "type": "integer", "minimum": 1 },
            "checksum": { "type": "string", "description": "SHA-256 validation signature value" },
            "account_id": { "type": "string", "description": "Masked banking account ledger address" },
            "amount": { "type": "number", "minimum": 0.01, "description": "Cleared purchase charge total ($)" },
            "credit_card_type": { "type": "string", "enum": ["Visa", "MasterCard", "Amex"] },
            "merchant": { "type": "string" },
            "status": { "type": "string", "enum": ["pending", "approved", "declined"] }
        },
        "required": ["event_id", "timestamp", "type", "sequence_id", "checksum", "account_id", "amount", "credit_card_type", "merchant", "status"]
    }
};

// Initialize Application
document.addEventListener('DOMContentLoaded', () => {
    initChart();
    connectWebSocket();
    setupEventListeners();
    
    // Initial schema load
    loadSchema('telemetry');
    
    // Draw SVG lines on resize/load
    setTimeout(drawTopologyLines, 500);
    window.addEventListener('resize', drawTopologyLines);
});

// Calculate centers and draw SVG connecting lines
function drawTopologyLines() {
    const svg = document.getElementById('topology-svg');
    const wrapper = document.getElementById('topology-wrapper-element');
    if (!svg || !wrapper) return;

    const prod = document.getElementById('node-producer');
    const kafka = document.getElementById('node-kafka');
    const cons = document.getElementById('node-consumer');

    const wRect = wrapper.getBoundingClientRect();
    if (wRect.width === 0) return; // Hidden or stacked

    const getCenter = (el) => {
        const r = el.getBoundingClientRect();
        return {
            x: r.left - wRect.left + r.width / 2,
            y: r.top - wRect.top + r.height / 2
        };
    };

    const cProd = getCenter(prod);
    const cKafka = getCenter(kafka);
    const cCons = getCenter(cons);

    // Apply paths
    const p1 = document.getElementById('path-prod-kafka');
    const p2 = document.getElementById('path-kafka-cons');

    p1.setAttribute('d', `M ${cProd.x} ${cProd.y} L ${cKafka.x} ${cKafka.y}`);
    p2.setAttribute('d', `M ${cKafka.x} ${cKafka.y} L ${cCons.x} ${cCons.y}`);

    // Update Motion paths for flow particles
    document.getElementById('anim-prod-kafka').setAttribute('path', `M ${cProd.x} ${cProd.y} L ${cKafka.x} ${cKafka.y}`);
    document.getElementById('anim-kafka-cons').setAttribute('path', `M ${cKafka.x} ${cKafka.y} L ${cCons.x} ${cCons.y}`);
}

// Setup Event Listeners
function setupEventListeners() {
    const simRunning = document.getElementById('sim-running');
    const simRate = document.getElementById('sim-rate');
    const simMix = document.getElementById('sim-mix');
    const injectCorrupt = document.getElementById('inject-corrupt');
    const injectGap = document.getElementById('inject-gap');
    const injectAnomaly = document.getElementById('inject-anomaly');
    const clearConsole = document.getElementById('btn-clear-console');
    const refreshMeta = document.getElementById('btn-refresh-meta');

    // Live update slider label text
    simRate.addEventListener('input', (e) => {
        document.getElementById('val-rate').innerText = e.target.value + 'ms';
    });

    // Handle inputs changes -> Send API update
    const handleSimulatorChange = () => {
        const payload = {
            running: simRunning.checked,
            interval_ms: parseInt(simRate.value, 10),
            event_type_mix: simMix.value,
            corrupt_rate: injectCorrupt.checked ? 0.45 : 0.0,
            gap_rate: injectGap.checked ? 0.35 : 0.0,
            anomaly_rate: injectAnomaly.checked ? 0.40 : 0.0
        };

        fetch('/api/simulator', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        })
        .then(res => {
            if (!res.ok) throw new Error('API update failure');
            return res.json();
        })
        .then(() => {
            logToConsole(`[SYSTEM] Simulator configuration synced successfully.`, 'system-msg');
        })
        .catch(err => {
            logToConsole(`[SYSTEM] [ERROR] Failed to update simulator: ${err.message}`, 'anomaly');
        });
    };

    simRunning.addEventListener('change', handleSimulatorChange);
    simRate.addEventListener('change', handleSimulatorChange);
    simMix.addEventListener('change', handleSimulatorChange);
    injectCorrupt.addEventListener('change', handleSimulatorChange);
    injectGap.addEventListener('change', handleSimulatorChange);
    injectAnomaly.addEventListener('change', handleSimulatorChange);

    clearConsole.addEventListener('click', () => {
        document.getElementById('terminal-body').innerHTML = '';
        logToConsole('[SYSTEM] Console buffer cleared.', 'system-msg');
    });

    // Kafka Metadata refresh button
    refreshMeta.addEventListener('click', () => {
        refreshMeta.innerHTML = `<i class="fa-solid fa-arrows-rotate fa-spin"></i> Refreshing...`;
        fetchKafkaMetadata().finally(() => {
            setTimeout(() => {
                refreshMeta.innerHTML = `<i class="fa-solid fa-arrows-rotate"></i> Refresh`;
            }, 600);
        });
    });

    // Dynamic Consumer Group Scaling Buttons
    const scaleButtons = document.querySelectorAll('.btn-scale');
    scaleButtons.forEach(btn => {
        btn.addEventListener('click', (e) => {
            const scale = parseInt(e.target.getAttribute('data-scale'), 10);
            
            // Optimistic update status
            document.getElementById('lbl-rebalance').innerText = "REBALANCING...";
            document.getElementById('node-consumer').classList.add('active');
            
            fetch('/api/consumer/scale', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ scale: scale })
            })
            .then(res => {
                if (!res.ok) throw new Error('Scale request rejected');
                return res.json();
            })
            .then(data => {
                scaleButtons.forEach(b => b.classList.remove('active'));
                e.target.classList.add('active');
                
                document.getElementById('lbl-active-consumers').innerText = `${scale} ACTIVE THREAD${scale > 1 ? 'S' : ''}`;
                logToConsole(`[SYSTEM] Scaling request processed. Consumer group scaled to ${scale} thread(s).`, 'system-msg');
                
                setTimeout(() => {
                    document.getElementById('lbl-rebalance').innerText = "Rebalancing OK";
                    document.getElementById('node-consumer').classList.remove('active');
                }, 3000); // Kafka local rebalancing simulation buffer
            })
            .catch(err => {
                logToConsole(`[SYSTEM] [ERROR] Scaling request failed: ${err.message}`, 'anomaly');
                document.getElementById('lbl-rebalance').innerText = "Rebalance Error";
            });
        });
    });

    // Schema registry tabs binding
    const tabButtons = document.querySelectorAll('.tab-btn');
    tabButtons.forEach(tab => {
        tab.addEventListener('click', (e) => {
            tabButtons.forEach(b => b.classList.remove('active'));
            e.target.classList.add('active');
            loadSchema(e.target.getAttribute('data-tab'));
        });
    });
}

function loadSchema(type) {
    const box = document.getElementById('schema-display-box');
    box.innerText = JSON.stringify(schemas[type], null, 4);
}

// Initialize ChartJS Component
function initChart() {
    const ctx = document.getElementById('throughputChart').getContext('2d');
    chart = new Chart(ctx, {
        type: 'line',
        data: {
            labels: chartLabels,
            datasets: [
                {
                    label: 'Telemetry',
                    borderColor: '#00f2fe',
                    backgroundColor: 'rgba(0, 242, 254, 0.05)',
                    borderWidth: 2,
                    pointRadius: 0,
                    tension: 0.3,
                    fill: true,
                    data: telemetryData
                },
                {
                    label: 'Transactions',
                    borderColor: '#a18cd1',
                    backgroundColor: 'rgba(161, 140, 209, 0.05)',
                    borderWidth: 2,
                    pointRadius: 0,
                    tension: 0.3,
                    fill: true,
                    data: transactionData
                },
                {
                    label: 'Anomalies',
                    borderColor: '#ff4b5c',
                    backgroundColor: 'rgba(255, 75, 92, 0.1)',
                    borderWidth: 2,
                    pointRadius: 0,
                    tension: 0.3,
                    fill: true,
                    data: anomalyData
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { color: '#64748b', font: { family: 'Outfit' } }
                },
                y: {
                    grid: { color: 'rgba(255, 255, 255, 0.03)' },
                    ticks: { color: '#64748b', font: { family: 'Outfit' } },
                    min: 0,
                    suggestedMax: 5
                }
            }
        }
    });
}

// Websocket Connection Controller
function connectWebSocket() {
    const wsUrl = `ws://${window.location.host}/ws`;
    const statusDot = document.getElementById('status-dot');
    const statusText = document.getElementById('status-text');

    statusDot.className = "pulse-dot red";
    statusText.innerText = "CONNECTING...";

    socket = new WebSocket(wsUrl);

    socket.onopen = () => {
        statusDot.className = "pulse-dot green";
        statusText.innerText = "ONLINE";
        logToConsole('[SYSTEM] Established connection to live analytics pipeline.', 'system-msg');
        if (reconnectTimer) {
            clearInterval(reconnectTimer);
            reconnectTimer = null;
        }

        // Pull initial configurations and metadata
        syncSimulatorConfig();
        fetchKafkaMetadata();
    };

    socket.onclose = () => {
        statusDot.className = "pulse-dot red";
        statusText.innerText = "OFFLINE";
        logToConsole('[SYSTEM] Pipeline connection disconnected. Retrying in 3 seconds...', 'anomaly');
        triggerTopologyIdle();

        if (!reconnectTimer) {
            reconnectTimer = setInterval(connectWebSocket, 3000);
        }
    };

    socket.onerror = (error) => {
        console.error('WebSocket Error: ', error);
    };

    socket.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        handleStreamPayload(msg);
    };
}

// Synchronize simulator settings on page load
function syncSimulatorConfig() {
    fetch('/api/simulator')
    .then(res => {
        if (!res.ok) throw new Error();
        return res.json();
    })
    .then(settings => {
        document.getElementById('sim-running').checked = settings.running;
        document.getElementById('sim-rate').value = settings.interval_ms;
        document.getElementById('val-rate').innerText = settings.interval_ms + 'ms';
        document.getElementById('sim-mix').value = settings.event_type_mix;
        
        document.getElementById('inject-corrupt').checked = settings.corrupt_rate > 0;
        document.getElementById('inject-gap').checked = settings.gap_rate > 0;
        document.getElementById('inject-anomaly').checked = settings.anomaly_rate > 0;
    })
    .catch(() => {
        logToConsole('[SYSTEM] [WARN] Failed to fetch current simulator config.', 'anomaly');
    });
}

// Fetch Kafka Metadata Table details
function fetchKafkaMetadata() {
    return fetch('/api/kafka/metadata')
    .then(res => {
        if (!res.ok) throw new Error('Failed to query partition metadata');
        return res.json();
    })
    .then(partitions => {
        const body = document.getElementById('metadata-table-body');
        body.innerHTML = '';
        
        partitions.forEach(p => {
            const row = document.createElement('tr');
            row.innerHTML = `
                <td><strong>Partition ${p.partition_id}</strong></td>
                <td class="table-meta">${p.leader}</td>
                <td><span class="badge info">[${p.replicas.join(', ')}]</span></td>
                <td><span class="badge info">[${p.isr.join(', ')}]</span></td>
                <td class="table-time">${p.start_offset}</td>
                <td class="table-time">${p.end_offset}</td>
                <td><strong>${p.message_count} logs</strong></td>
            `;
            body.appendChild(row);
        });
    })
    .catch(err => {
        console.warn(err);
        document.getElementById('metadata-table-body').innerHTML = `
            <tr><td colspan="7" class="loading-meta text-red">Error querying broker partition leaders. Verify Kafka connection.</td></tr>
        `;
    });
}

// Handle all messages arriving via WebSocket
function handleStreamPayload(data) {
    switch (data.msg_type) {
        case 'init':
            lastMetrics = data.metrics;
            updateMetricsDOM(lastMetrics);
            renderInitialAnomalies(data.anomalies);
            document.getElementById('kafka-meta').innerText = `Topic: ${data.topic} • Group: ${data.group}`;
            
            // Set scaling selector state on load
            const currentScale = lastMetrics.active_consumers || 1;
            document.getElementById('lbl-active-consumers').innerText = `${currentScale} ACTIVE THREAD${currentScale > 1 ? 'S' : ''}`;
            const scaleButtons = document.querySelectorAll('.btn-scale');
            scaleButtons.forEach(b => {
                if (parseInt(b.getAttribute('data-scale'), 10) === currentScale) {
                    b.classList.add('active');
                } else {
                    b.classList.remove('active');
                }
            });
            break;

        case 'event':
            flashNodeGlows();
            renderIncomingEvent(data.event, data.meta);
            break;

        case 'anomaly':
            renderAnomalyAlert(data.anomaly);
            break;

        case 'metrics':
            lastMetrics = data.metrics;
            updateMetricsDOM(lastMetrics);
            pushChartData(lastMetrics);
            
            // Adjust SVG particle speeds dynamically based on throughput
            adjustParticleFlowSpeed(lastMetrics.throughput);
            
            // Periodically refresh partition offsets table
            if (Math.random() < 0.2) { // 20% chance every metric tick (approx 5s)
                fetchKafkaMetadata();
            }
            break;
    }
}

// Dynamically scale flow speeds based on messages per second
function adjustParticleFlowSpeed(throughput) {
    const p1Anim = document.getElementById('anim-prod-kafka');
    const p2Anim = document.getElementById('anim-kafka-cons');
    const p1 = document.getElementById('particle-prod-kafka');
    const p2 = document.getElementById('particle-kafka-cons');

    if (throughput === 0) {
        p1.style.display = 'none';
        p2.style.display = 'none';
    } else {
        p1.style.display = 'block';
        p2.style.display = 'block';
        
        // Faster throughput = shorter duration (e.g. 10 msg/s -> 0.2s duration)
        const dur = Math.max(0.15, 2.0 / throughput) + 's';
        p1Anim.setAttribute('dur', dur);
        p2Anim.setAttribute('dur', dur);
    }
}

// Update basic dashboard stats
function updateMetricsDOM(metrics) {
    document.getElementById('stat-total').innerText = metrics.total_processed.toLocaleString();
    document.getElementById('stat-telemetry').innerText = metrics.total_telemetry.toLocaleString();
    document.getElementById('stat-transactions').innerText = metrics.total_transaction.toLocaleString();
    document.getElementById('stat-anomalies').innerText = metrics.total_anomalies.toLocaleString();
    document.getElementById('stat-throughput').innerText = metrics.throughput.toFixed(1);
    document.getElementById('stat-latency').innerText = metrics.avg_latency_ms.toFixed(1);

    const anomalyCard = document.getElementById('card-anomalies');
    if (metrics.total_anomalies > 0) {
        anomalyCard.classList.add('active');
    } else {
        anomalyCard.classList.remove('active');
    }
}

// Append new metric points to visual graphs
function pushChartData(metrics) {
    const timestampLabel = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    
    chartLabels.push(timestampLabel);
    chartLabels.shift();

    const totalNew = metrics.throughput;
    let teleSec = 0;
    let tranSec = 0;
    
    if (totalNew > 0) {
        const sumTypes = (metrics.total_telemetry + metrics.total_transaction) || 1;
        const teleRatio = metrics.total_telemetry / sumTypes;
        teleSec = parseFloat((totalNew * teleRatio).toFixed(1));
        tranSec = parseFloat((totalNew * (1 - teleRatio)).toFixed(1));
    }

    telemetryData.push(teleSec);
    telemetryData.shift();

    transactionData.push(tranSec);
    transactionData.shift();

    let anomaliesThisSec = metrics.total_anomalies - (chart.data.datasets[2].data.reduce((a,b)=>a+b,0) ? metrics.total_anomalies : 0);
    anomalyData.push(Math.max(0, anomaliesThisSec));
    anomalyData.shift();

    chart.update('none');
}

// Draw console entries
function logToConsole(message, cssClass = '') {
    const consoleBody = document.getElementById('terminal-body');
    const line = document.createElement('div');
    line.className = `terminal-line ${cssClass}`;
    
    const timeStr = new Date().toLocaleTimeString([], { hour12: false });
    line.innerText = `[${timeStr}] ${message}`;

    consoleBody.appendChild(line);
    consoleBody.scrollTop = consoleBody.scrollHeight;

    while (consoleBody.children.length > maxConsoleLines) {
        consoleBody.removeChild(consoleBody.firstChild);
    }
}

// Process single event stream update
function renderIncomingEvent(event, meta) {
    let message = "";
    let cssClass = "telemetry";

    // Bind thread ID to console class (Thread-1 -> thread-1, etc.)
    const threadClass = meta.consumer_id ? meta.consumer_id.toLowerCase() : '';

    if (event.type === 'telemetry') {
        message = `[${meta.consumer_id}] Part ${meta.partition} | Off ${meta.offset} | Recv: ${event.device_id} (Seq: ${event.sequence_id}, Temp: ${event.temperature.toFixed(1)}°C) - Integrity: ${meta.valid_checksum ? 'PASS' : 'FAIL'}`;
    } else {
        cssClass = "transaction";
        message = `[${meta.consumer_id}] Part ${meta.partition} | Off ${meta.offset} | Recv: Acc ${event.account_id} (Seq: ${event.sequence_id}, Merchant: ${event.merchant}, Amt: $${event.amount.toFixed(2)}) - Integrity: ${meta.valid_checksum ? 'PASS' : 'FAIL'}`;
    }

    logToConsole(message, `${cssClass} ${threadClass}`);
}

// Process anomaly triggers
function renderAnomalyAlert(anom) {
    const typeLabel = anom.type.toUpperCase().replace('_', ' ');
    const logMsg = `[ALERT] [${typeLabel}] (${anom.severity.toUpperCase()}) ${anom.description}`;
    logToConsole(logMsg, 'anomaly');
    prependAnomalyRow(anom);
}

function renderInitialAnomalies(anoms) {
    const body = document.getElementById('anomaly-table-body');
    if (anoms && anoms.length > 0) {
        body.innerHTML = '';
        anoms.forEach(anom => {
            prependAnomalyRow(anom);
        });
    }
}

function prependAnomalyRow(anom) {
    const body = document.getElementById('anomaly-table-body');
    const emptyRow = body.querySelector('.empty-row');
    if (emptyRow) {
        body.removeChild(emptyRow);
    }

    const row = document.createElement('tr');
    
    const timeStr = new Date(anom.timestamp).toLocaleTimeString([], { hour12: false });
    const dateStr = new Date(anom.timestamp).toLocaleDateString([], { month: 'short', day: 'numeric' });

    let badgeClass = "info";
    if (anom.type === "integrity_error") badgeClass = "danger";
    else if (anom.type === "sequence_gap") badgeClass = "warning";

    row.innerHTML = `
        <td class="table-time"><strong>${timeStr}</strong> <br><small>${dateStr}</small></td>
        <td><span class="badge ${badgeClass}">${anom.type.replace('_', ' ')}</span></td>
        <td class="table-meta">${anom.event_id}</td>
        <td>${anom.description}</td>
        <td><span class="severity-pill ${anom.severity}">${anom.severity}</span></td>
        <td class="table-meta">${anom.metadata}</td>
    `;

    body.insertBefore(row, body.firstChild);

    while (body.children.length > 30) {
        body.removeChild(body.lastChild);
    }
}

// Topology animations triggered on live message events
function flashNodeGlows() {
    const prod = document.getElementById('node-producer');
    const kafka = document.getElementById('node-kafka');
    const cons = document.getElementById('node-consumer');

    prod.classList.add('active');
    kafka.classList.add('active');
    cons.classList.add('active');

    setTimeout(() => {
        prod.classList.remove('active');
        kafka.classList.remove('active');
        cons.classList.remove('active');
    }, 450);
}

function triggerTopologyIdle() {
    document.getElementById('node-producer').classList.remove('active');
    document.getElementById('node-kafka').classList.remove('active');
    document.getElementById('node-consumer').classList.remove('active');
}
