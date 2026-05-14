import * as Redis from 'ioredis'

export { Redis }

export namespace CoaRedis {
  export interface Dic<T> {
    [key: string]: T
  }

  /** cache warp miss 后的 Redis 锁等待配置，用于多实例部署下合并同 key 回源请求 */
  export interface CacheLockConfig {
    /** 是否启用 Redis 锁请求合并；默认启用，设置为 false 后 miss 会直接执行 worker */
    enabled?: boolean
    /** 锁的过期时间，单位毫秒；启用 renew 时会自动续期，默认 3000 */
    lockMs?: number
    /** 未抢到锁时等待缓存回填的最长时间，单位毫秒；默认 lockMs * 10 */
    waitMs?: number
    /** 未抢到锁时两次重读缓存之间的基础等待时间，单位毫秒，默认 50 */
    intervalMs?: number
    /** 等待间隔的随机抖动范围，单位毫秒；实际等待为 intervalMs + random(0, jitterMs)，默认 50 */
    jitterMs?: number
    /** 持有锁执行 worker 期间是否自动续期，避免慢 SQL 超过 lockMs 后锁提前失效；默认启用 */
    renew?: boolean
    /** 锁续期间隔，单位毫秒；默认 lockMs / 3，且不低于 100 */
    renewIntervalMs?: number
    /** 看门狗最大续期时间，单位毫秒；超过后停止续期，0 表示不限制，默认 0 */
    maxRenewMs?: number
    /** 等待缓存回填超时后的策略；throw 表示抛错保护 MySQL，query 表示降级执行 worker，默认 throw */
    timeoutStrategy?: 'throw' | 'query'
  }

  export interface Config {
    host: string
    port: number
    db: number
    password: string
    prefix: string
    trace: boolean
    /** 全局默认 cache lock 配置；表级/调用级配置可以覆盖它 */
    cacheLock?: CacheLockConfig
  }

  export type CacheDelete = [string, string[]]
}
