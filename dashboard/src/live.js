import { HubConnectionBuilder, LogLevel } from '@microsoft/signalr'

// Live mode: the Function publishes one "batch" message per Event Hubs batch
// (see stratoflow_stream in function_app.py). SignalR's serverless negotiate
// call goes to {functionUrl}/api/negotiate.
export async function connectLive(functionUrl, onBatch, onStatus) {
  const base = functionUrl.trim().replace(/\/+$/, '')
  const connection = new HubConnectionBuilder()
    .withUrl(`${base}/api`, { withCredentials: false }) // no cookies: CORS stays a plain origin check
    .withAutomaticReconnect()
    .configureLogging(LogLevel.Warning)
    .build()
  connection.on('batch', onBatch)
  connection.onreconnecting(() => onStatus('Reconnecting to Azure.'))
  connection.onreconnected(() => onStatus('Connected. Numbers update with every batch.'))
  connection.onclose(() => onStatus('Disconnected.'))
  await connection.start()
  onStatus('Connected. Numbers update with every batch.')
  return connection
}
