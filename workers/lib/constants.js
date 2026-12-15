'use strict'

const ACTION_TYPES = {
  // Container actions
  SWITCH_CONTAINER: 'switchContainer',
  SWITCH_COOLING_SYSTEM: 'switchCoolingSystem',
  SET_TANK_ENABLED: 'setTankEnabled',
  SET_AIR_EXHAUST_ENABLED: 'setAirExhaustEnabled',
  RESET_COOLING_SYSTEM: 'resetCoolingSystem',
  SET_LIQUID_SUPPLY_TEMPERATURE: 'setLiquidSupplyTemperature',
  SET_TEMPERATURE_SETTINGS: 'setTemperatureSettings',
  SET_COOLING_FAN_THRESHOLD: 'setCoolingFanThreshold',
  SWITCH_SOCKET: 'switchSocket',
  RESET_ALARM: 'resetAlarm',
  RESET_CONTAINER: 'resetContainer',
  EMERGENCY_STOP: 'emergencyStop',
  MAINTENANCE: 'maintenance',

  // Miner actions
  REBOOT: 'reboot',
  SET_POWER_MODE: 'setPowerMode',
  SET_LED: 'setLED',
  SETUP_POOLS: 'setupPools',
  DOWNLOAD_LOGS: 'downloadLogs',

  // Thing actions
  REGISTER_THING: 'registerThing',
  UPDATE_THING: 'updateThing',
  FORGET_THINGS: 'forgetThings',

  RACK_REBOOT: 'rackReboot',

  REGISTER_CONFIG: 'registerConfig',
  UPDATE_CONFIG: 'updateConfig',
  DELETE_CONFIG: 'deleteConfig'
}

// Actions that go through the write-call pipeline for transport reasons but do not
// change anything on the thing — they only read data back off it. Callers need the
// thing's read level for these, not its write level, so read-only users can use them.
const READ_ONLY_ACTIONS = [ACTION_TYPES.DOWNLOAD_LOGS]

const MS_24_HOURS = 24 * 60 * 60 * 1000
const DAILY_5_MIN_INTERVALS = 288

const OPTIONAL_CONFIGS = [
  { name: 'aggr.stats', key: 'aggrStats' },
  { name: 'aggr.data', key: 'aggrData' },
  { name: 'cross.aggr.action', key: 'crossAggrAction' },
  { name: 'global.config', key: 'globalConfig' },
  { name: 'aggr.crossthg', key: 'aggrCrossthg' }
]

const PERMISSION_LEVELS = {
  READ: 'r',
  WRITE: 'w',
  READ_WRITE: 'rw'
}

const COMMENT_ACTION = {
  ADD: 'saveThingComment',
  EDIT: 'editThingComment',
  DELETE: 'deleteThingComment'
}

const RPC_METHODS = [
  { name: 'registerRack', op: 'w' },
  { name: 'forgetRacks', op: 'w' },
  { name: 'listRacks', op: 'r' },
  { name: 'listThings', op: 'r' },
  { name: 'getThingsCount', op: 'r' },
  { name: 'getHistoricalLogs', op: 'r' },
  { name: 'saveHistoricalLog', op: 'w' },
  { name: 'forgetThings', op: 'w' },
  { name: 'tailLog', op: 'r' },
  { name: 'tailLogMulti', op: 'r' },
  { name: 'saveThingComment', op: 'w' },
  { name: 'editThingComment', op: 'w' },
  { name: 'deleteThingComment', op: 'w' },
  { name: 'pushAction', op: 'w' },
  { name: 'pushActionsBatch', op: 'w' },
  { name: 'setGlobalConfig', op: 'w' },
  { name: 'getGlobalConfig', op: 'r' },
  { name: 'getAction', op: 'r' },
  { name: 'voteAction', op: 'w' },
  { name: 'queryActions', op: 'r' },
  { name: 'getActionsBatch', op: 'r' },
  { name: 'cancelActionsBatch', op: 'w' },
  { name: 'getWrkExtData', op: 'r' },
  { name: 'setWrkExtData', op: 'w' },
  { name: 'tailLogCustomRangeAggr', op: 'r' },
  { name: 'getWrkConf', op: 'r' },
  { name: 'getThingConf', op: 'r' },
  { name: 'getWrkSettings', op: 'r' },
  { name: 'saveWrkSettings', op: 'w' },
  { name: 'getConfigs', op: 'r' },
  { name: 'storeFile', op: 'w' },
  { name: 'loadFile', op: 'r' },
  { name: 'removeFile', op: 'w' },
  { name: 'listFirmwares', op: 'r' },
  { name: 'setAlertParams', op: 'w' }
]

const INVALID_ACTIONS_ERRORS = [
  'UNKNOWN_METHOD',
  'CHANNEL_CLOSED'
]

const INSTANT_ACTIONS = new Set([
  ACTION_TYPES.REGISTER_THING,
  ACTION_TYPES.UPDATE_THING
])

const INSTANT_ACTION_CALL_TIMEOUT_MS = 10000

// Per-action rack-call timeouts for actions that outlive the default 30s RPC timeout.
// downloadLogs streams a multi-MB archive from the miner; the miner worker's own
// budget is up to 3 attempts x 60s socket timeout, so the call must outlast that.
const ACTION_CALL_TIMEOUTS_MS = {
  downloadLogs: 210000
}

const DEFAULT_TIMEZONE = 'UTC'

const DISALLOWED_QUERY_OPERATORS = ['$where', '$expr']

const CONFIG_TYPES = {
  POOL: 'pool'
}

/**
 * Default action config resolvers - maps actions to their config resolution rules
 * The full config object is passed to the device worker which handles transformation
 *
 * conf.ork.actionConfigResolvers can override these per action: an override replaces the
 * whole entry for that action (see the merge in aggr.proc.ork.wrk.js), so it must restate
 * requiredPerms / requiredReadPerms itself.
 *
 * Structure:
 * {
 *   [actionName]: {
 *     configIdParam: string,  // Param field containing the config ID
 *     configType: string,     // Config type prefix in DB (e.g., 'pool' -> 'pool:configId')
 *     requiredPerms: string[],    // Write perms the submitter and voters need on top of the thing type
 *     requiredReadPerms: string[] // Perms the submitter needs at read or write level on top of the thing type
 *   }
 * }
 */
const DEFAULT_ACTION_CONFIG_RESOLVERS = {
  // setupPools runs on the miners, so the miner write permission (the thing type) is
  // what authorizes the change, for the submitter and for voters alike. pool_config is
  // only read, to look up the approved config behind poolConfigId at submission,
  // so the submitter needs pool_config read and voters need nothing on pool_config.
  setupPools: {
    configIdParam: 'poolConfigId',
    configType: 'pool',
    requiredReadPerms: ['pool_config']
  }
}

module.exports = {
  ACTION_TYPES,
  READ_ONLY_ACTIONS,
  MS_24_HOURS,
  DAILY_5_MIN_INTERVALS,
  OPTIONAL_CONFIGS,
  PERMISSION_LEVELS,
  COMMENT_ACTION,
  RPC_METHODS,
  INVALID_ACTIONS_ERRORS,
  INSTANT_ACTIONS,
  INSTANT_ACTION_CALL_TIMEOUT_MS,
  ACTION_CALL_TIMEOUTS_MS,
  DEFAULT_TIMEZONE,
  DISALLOWED_QUERY_OPERATORS,
  CONFIG_TYPES,
  DEFAULT_ACTION_CONFIG_RESOLVERS
}
