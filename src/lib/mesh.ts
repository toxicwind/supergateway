import { Logger } from '../types.js'

export interface MeshHeartbeat {
  serviceName: string
  transport: 'sse' | 'streamable'
  port: number
  activeSessions: number
  pid?: number
  samplingSupported: boolean
}

type MeshLogEntry = {
  timestamp: string
  level: string
  message: string
  meta?: any
}

export class MeshService {
  private interval: NodeJS.Timeout | null = null
  private token: string | null = null
  private currentSessions = 0
  private logQueue: MeshLogEntry[] = []

  constructor(
    private options: {
      meshUrl: string
      serviceName: string
      transport: 'sse' | 'streamable'
      port: number
      logger: Logger
      samplingSupported?: boolean
    },
  ) {}

  updateSessionCount(delta: number) {
    this.currentSessions = Math.max(0, this.currentSessions + delta)
    void this.sendHeartbeat()
  }

  forwardLog(level: string, message: string, meta?: any) {
    this.logQueue.push({
      timestamp: new Date().toISOString(),
      level,
      message,
      meta,
    })

    if (this.logQueue.length >= 10 && this.token) {
      void this.flushLogs()
    }
  }

  start() {
    this.options.logger.info(
      `Starting Mesh Heartbeat to ${this.options.meshUrl} for service ${this.options.serviceName}`,
    )
    void this.sendHeartbeat()
    this.interval = setInterval(() => {
      void this.sendHeartbeat()
    }, 30000)
  }

  stop() {
    if (this.interval) {
      clearInterval(this.interval)
      this.interval = null
    }
  }

  private async flushLogs() {
    if (!this.token || this.logQueue.length === 0) return

    const logs = [...this.logQueue]
    this.logQueue = []

    try {
      await fetch(`${this.options.meshUrl}/mesh/logs`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Mesh-Token': this.token,
        },
        body: JSON.stringify({
          serviceName: this.options.serviceName,
          logs,
        }),
      })
    } catch (err) {
      this.options.logger.warn(`Mesh log forward failed: ${err}`)
      // drop logs on failure to avoid unbounded growth
    }
  }

  private async sendHeartbeat() {
    const heartbeat: MeshHeartbeat = {
      serviceName: this.options.serviceName,
      transport: this.options.transport,
      port: this.options.port,
      activeSessions: this.currentSessions,
      pid: process.pid,
      samplingSupported: this.options.samplingSupported ?? false,
    }

    try {
      const headers: Record<string, string> = {
        'Content-Type': 'application/json',
      }
      if (this.token) {
        headers['X-Mesh-Token'] = this.token
      }

      const response = await fetch(`${this.options.meshUrl}/mesh/register`, {
        method: 'POST',
        headers,
        body: JSON.stringify(heartbeat),
      })

      if (!response.ok) {
        const text = await response.text()
        this.options.logger.warn(
          `Mesh heartbeat failed (status ${response.status}): ${text}`,
        )
        return
      }

      const newToken = response.headers.get('X-Mesh-Token')
      if (newToken) {
        this.token = newToken
      }

      this.options.logger.debug('Mesh heartbeat sent successfully')

      if (this.logQueue.length) {
        await this.flushLogs()
      }
    } catch (err) {
      this.options.logger.warn(`Failed to send mesh heartbeat: ${err}`)
    }
  }
}
