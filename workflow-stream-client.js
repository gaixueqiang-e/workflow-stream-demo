/*
 * PROTOTYPE: framework-free client for the Agent Server workflow SSE protocol.
 * Browser: window.WorkflowStreamClient
 * Node/CommonJS: require('./workflow-stream-client.js')
 */
(function attachWorkflowStreamClient(root, factory) {
  const api = factory()
  if (typeof module === 'object' && module.exports) module.exports = api
  root.WorkflowStreamClient = api
})(typeof globalThis !== 'undefined' ? globalThis : this, function createApi() {
  'use strict'

  const SCHEMA_VERSION = '1.1.0'
  const TERMINAL_EVENTS = new Set([
    'workflow_task_end',
    'workflow_task_exception',
    'workflow_task_cancelled',
  ])

  class WorkflowStreamError extends Error {
    constructor(message, options = {}) {
      super(message)
      this.name = 'WorkflowStreamError'
      this.status = options.status || 0
      this.payload = options.payload
    }
  }

  function createState() {
    return {
      schemaVersion: SCHEMA_VERSION,
      run: {
        id: null,
        requestId: null,
        status: 'idle',
        startedAt: null,
        endedAt: null,
        error: null,
        interrupt: null,
      },
      answer: {
        content: '',
        reasoning: '',
        isStreaming: false,
        sourceNodeId: null,
        sourceModelCallId: null,
      },
      primaryNodeId: null,
      finalOutput: null,
      items: {},
      order: [],
      pendingToolParents: {},
      events: [],
      sequence: 0,
    }
  }

  function isObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value)
  }

  function maybeParseJson(value) {
    if (typeof value !== 'string') return value
    const text = value.trim()
    if (!text || !['{', '['].includes(text[0])) return value
    try {
      return JSON.parse(text)
    } catch (_error) {
      return value
    }
  }

  function sanitizeDisplayValue(value) {
    const parsed = maybeParseJson(value)
    if (Array.isArray(parsed)) return parsed.map(sanitizeDisplayValue)
    if (!isObject(parsed)) return parsed

    return Object.fromEntries(
      Object.entries(parsed)
        .filter(([key]) => !key.startsWith('__'))
        .map(([key, item]) => [key, sanitizeDisplayValue(item)])
    )
  }

  function hasMeaningfulValue(value) {
    if (value === null || value === undefined) return false
    if (typeof value === 'string') return value.trim().length > 0
    if (Array.isArray(value)) return value.length > 0
    if (!isObject(value)) return true
    const values = Object.values(value)
    return values.length > 0 && values.some(hasMeaningfulValue)
  }

  function mergeOutput(previous, next) {
    if (hasMeaningfulValue(next)) return next
    if (hasMeaningfulValue(previous)) return previous
    return next === undefined ? previous : next
  }

  function isTerminalItemStatus(status) {
    return ['success', 'error', 'cancelled'].includes(status)
  }

  function isTerminalRunStatus(status) {
    return ['success', 'error', 'cancelled', 'incomplete'].includes(status)
  }

  function cloneValue(value) {
    if (Array.isArray(value)) return value.map(cloneValue)
    if (!isObject(value)) return value
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, cloneValue(item)])
    )
  }

  function nodeExecutionKey(event) {
    if (event.node_execution_key) return String(event.node_execution_key)
    const parts = []
    if (event.parent_uid && event.parent_uid !== event.node_uid) parts.push(event.parent_uid)
    if (event.__sub_flow_id) parts.push(event.__sub_flow_id)
    if (event.node_uid) parts.push(event.node_uid)
    return parts.join('::') || String(event.run_id || '')
  }

  function toolExecutionKey(event) {
    if (event.event_execution_key) return String(event.event_execution_key)
    return [
      nodeExecutionKey(event),
      'tool',
      event.tool_uid || event.tool_name || 'unknown',
      event.run_id || '',
    ].join('::')
  }

  function modelExecutionKey(event) {
    if (event.event_execution_key) return String(event.event_execution_key)
    return [nodeExecutionKey(event), 'chat', event.run_id || ''].join('::')
  }

  function toolCorrelationKey(event, toolName) {
    return [event.__request_id || '', event.node_uid || '', toolName || ''].join('::')
  }

  function extractToolCalls(event) {
    const payload = maybeParseJson(event.data ?? event.output)
    const calls = Array.isArray(payload)
      ? payload
      : payload?.tool_calls || payload?.additional_kwargs?.tool_calls || []
    if (!Array.isArray(calls)) return []
    return calls
      .map((call) => ({
        name: call?.function?.name || call?.name || '',
        input: maybeParseJson(call?.function?.arguments ?? call?.arguments ?? null),
      }))
      .filter((call) => call.name)
  }

  function comparableToolInput(value) {
    const parsed = maybeParseJson(value)
    if (Array.isArray(parsed)) return parsed.map(comparableToolInput)
    if (!isObject(parsed)) return parsed
    return Object.fromEntries(
      Object.entries(parsed)
        .filter(([key]) => key !== 'graph_state_keys' && !key.startsWith('__'))
        .map(([key, item]) => [key, comparableToolInput(item)])
    )
  }

  function sameValue(left, right) {
    if (Object.is(left, right)) return true
    if (Array.isArray(left) || Array.isArray(right)) {
      return Array.isArray(left) && Array.isArray(right) &&
        left.length === right.length && left.every((item, index) => sameValue(item, right[index]))
    }
    if (!isObject(left) || !isObject(right)) return false
    const leftKeys = Object.keys(left).sort()
    const rightKeys = Object.keys(right).sort()
    return leftKeys.length === rightKeys.length &&
      leftKeys.every((key, index) => key === rightKeys[index] && sameValue(left[key], right[key]))
  }

  function rememberToolCallParents(state, event) {
    if (event.type !== 'tool_calls') return
    const parentId = nodeExecutionKey(event)
    extractToolCalls(event).forEach((toolCall) => {
      const key = toolCorrelationKey(event, toolCall.name)
      if (!state.pendingToolParents[key]) state.pendingToolParents[key] = []
      state.pendingToolParents[key].push({ parentId, input: comparableToolInput(toolCall.input) })
    })
  }

  function takeToolCallParent(state, event) {
    const key = toolCorrelationKey(event, event.tool_name)
    const candidates = state.pendingToolParents[key]
    if (!candidates?.length) return null
    const data = isObject(event.data) ? event.data : {}
    const eventInput = event.event === 'on_tool_end' ? data.input : data.input ?? data
    const comparableInput = comparableToolInput(eventInput)
    const matchedIndex = candidates.findIndex((candidate) =>
      hasMeaningfulValue(candidate.input) && sameValue(candidate.input, comparableInput)
    )
    const [candidate] = candidates.splice(matchedIndex >= 0 ? matchedIndex : 0, 1)
    if (!candidates.length) delete state.pendingToolParents[key]
    return candidate.parentId
  }

  function eventItemKey(event) {
    if (event.event === 'on_tool_start' || event.event === 'on_tool_end') {
      return toolExecutionKey(event)
    }
    if (String(event.event || '').startsWith('on_chat_model_')) {
      return modelExecutionKey(event)
    }
    return nodeExecutionKey(event)
  }

  function eventTime(event, receivedAt) {
    const explicit = event.occur_time || event.timestamp || event.time
    if (typeof explicit === 'number') return explicit
    const parsed = explicit ? Date.parse(explicit) : NaN
    return Number.isNaN(parsed) ? receivedAt : parsed
  }

  function ensureItem(state, key, seed = {}) {
    if (!key) return null
    if (!state.items[key]) {
      state.items[key] = {
        id: key,
        parentId: null,
        kind: 'node',
        name: 'Unknown node',
        nodeClass: 'UnknownNode',
        status: 'running',
        runId: null,
        requestId: null,
        subFlowId: null,
        loopIndex: null,
        startedAt: null,
        endedAt: null,
        durationMs: null,
        input: null,
        output: null,
        model: null,
        tool: null,
        stream: {
          content: '',
          reasoning: '',
          toolCalls: [],
          chunks: [],
        },
        messages: [],
        errors: [],
        rawEventIndexes: [],
        firstSeen: state.sequence,
        ...seed,
      }
      state.order.push(key)
    }
    return state.items[key]
  }

  function applyCommonMetadata(item, event) {
    if (!item) return
    item.runId = event.run_id || item.runId
    item.requestId = event.__request_id || item.requestId
    item.subFlowId = event.__sub_flow_id ?? item.subFlowId
    item.loopIndex = event.__loop_index ?? item.loopIndex
    item.nodeClass = event.node_class || item.nodeClass
    item.originalNodeId = event.node_uid || item.originalNodeId || null
  }

  function resolveChainParent(state, event) {
    if (event.execution_parent_key) return String(event.execution_parent_key)
    if (event.parent_uid) return String(event.parent_uid)
    return null
  }

  function isTopLevelModelEvent(state, event) {
    const parentNodeId = nodeExecutionKey(event)
    if (!parentNodeId || event.execution_parent_key) return false
    const parent = state.items[parentNodeId]
    return !parent?.parentId
  }

  function activateAnswerSource(state, event, modelCallId) {
    if (!isTopLevelModelEvent(state, event) || isTerminalRunStatus(state.run.status)) {
      return false
    }
    const parentNodeId = nodeExecutionKey(event)
    if (state.answer.sourceModelCallId !== modelCallId) {
      state.answer.content = ''
      state.answer.reasoning = ''
    }
    state.primaryNodeId = parentNodeId
    state.answer.sourceNodeId = parentNodeId
    state.answer.sourceModelCallId = modelCallId
    state.answer.isStreaming = true
    return true
  }

  function extractFinalOutput(event) {
    if (event.event === 'workflow_task_end') {
      const result = event.result || {}
      return result.input_params ?? result.output_params ?? result.output ?? null
    }
    if (event.node_class === 'EndNode') {
      return event.output_params ?? event.input_params ?? null
    }
    return null
  }

  function findHitlItem(state, event, statuses = ['running', 'waiting']) {
    const explicitKey = event.node_execution_key || event.node_uid
    if (explicitKey && state.items[String(explicitKey)]?.nodeClass === 'HITLNode') {
      return state.items[String(explicitKey)]
    }
    const candidates = state.order
      .map((key) => state.items[key])
      .filter((item) =>
        item?.kind === 'node' &&
        item.nodeClass === 'HITLNode' &&
        statuses.includes(item.status) &&
        (!event.__request_id || !item.requestId || item.requestId === event.__request_id)
      )
    return candidates.length === 1 ? candidates[0] : null
  }

  function finishEventNode(state, event, timestamp, rawEventIndex, status, message) {
    if (!event.node_execution_key && !event.node_uid && !event.node_class) return
    const key = nodeExecutionKey(event)
    const item = ensureItem(state, key)
    if (!item) return
    applyCommonMetadata(item, event)
    item.kind = 'node'
    item.name = event.node_name || item.name
    item.parentId = item.parentId || resolveChainParent(state, event)
    item.startedAt = item.startedAt || timestamp
    item.status = status
    item.endedAt = timestamp
    item.durationMs = Math.max(0, item.endedAt - item.startedAt)
    item.output = mergeOutput(item.output, {
      error: message,
      failureStage: event.failure_stage || null,
    })
    if (message && !item.errors.includes(message)) item.errors.push(message)
    item.rawEventIndexes.push(rawEventIndex)
  }

  function answerTextFromOutput(value) {
    const normalized = sanitizeDisplayValue(value)
    if (typeof normalized === 'string') return normalized
    if (!isObject(normalized)) return ''
    for (const key of ['output', 'answer', 'text', 'content', 'result']) {
      if (typeof normalized[key] === 'string' && normalized[key].trim()) {
        return normalized[key]
      }
    }
    return ''
  }

  function consumeEvent(state, event, receivedAt = Date.now()) {
    if (!state || !event || typeof event !== 'object') return state
    state.sequence += 1
    const timestamp = eventTime(event, receivedAt)
    const rawEventIndex = state.events.length
    state.events.push({ ...event, __received_at: timestamp })

    if (event.__request_id) state.run.requestId = event.__request_id
    if (isTerminalRunStatus(state.run.status) && !TERMINAL_EVENTS.has(event.event)) {
      return state
    }

    if (event.event === 'workflow_task_start') {
      if (!isTerminalRunStatus(state.run.status)) {
        state.run.id = event.run_id || event.__request_id || state.run.id
        state.run.requestId = event.__request_id || state.run.requestId
        state.run.status = 'running'
        state.run.startedAt = state.run.startedAt || timestamp
        state.run.endedAt = null
        state.run.error = null
        state.run.interrupt = null
        state.order.forEach((key) => {
          if (state.items[key]?.status === 'waiting') state.items[key].status = 'running'
        })
      }
    }

    if (event.event === 'on_chain_start' || event.event === 'on_chain_end') {
      const key = nodeExecutionKey(event)
      const item = ensureItem(state, key)
      if (item) {
        applyCommonMetadata(item, event)
        item.kind = 'node'
        item.name = event.node_name || item.name
        item.parentId = item.parentId || resolveChainParent(state, event)
        item.startedAt = item.startedAt || timestamp
        item.rawEventIndexes.push(rawEventIndex)

        if (event.event === 'on_chain_start') {
          if (!isTerminalItemStatus(item.status)) item.status = 'running'
          if (!hasMeaningfulValue(item.input)) {
            item.input = sanitizeDisplayValue(event.input_params)
          }
          if (event.node_class === 'LLMNode' && !event.execution_parent_key) {
            state.primaryNodeId = key
            state.answer.sourceNodeId = key
          }
        } else {
          if (!isTerminalItemStatus(item.status)) {
            item.status = 'success'
            item.endedAt = timestamp
            item.durationMs = Math.max(0, item.endedAt - item.startedAt)
            item.output = mergeOutput(
              item.output,
              sanitizeDisplayValue(event.output_params)
            )
          }
        }

        const finalOutput = extractFinalOutput(event)
        if (finalOutput !== null && hasMeaningfulValue(finalOutput)) {
          state.finalOutput = sanitizeDisplayValue(finalOutput)
          const finalText = answerTextFromOutput(finalOutput)
          if (finalText) state.answer.content = finalText
        }
      }
    }

    if (event.event === 'on_tool_start' || event.event === 'on_tool_end') {
      const key = toolExecutionKey(event)
      const item = ensureItem(state, key, { kind: 'tool', nodeClass: 'ToolCall' })
      if (item) {
        applyCommonMetadata(item, event)
        const isEnd = event.event === 'on_tool_end'
        const output = sanitizeDisplayValue(event.data?.output)
        const failed = isEnd && isObject(output) && output.success === false
        item.kind = 'tool'
        item.name = event.tool_name || item.name
        const correlatedParent = !item.parentId ? takeToolCallParent(state, event) : null
        item.parentId =
          item.parentId || correlatedParent || event.execution_parent_key || nodeExecutionKey(event) || null
        item.startedAt = item.startedAt || timestamp
        if (isEnd) {
          if (!isTerminalItemStatus(item.status)) item.status = failed ? 'error' : 'success'
        } else if (!isTerminalItemStatus(item.status)) {
          item.status = 'running'
        }
        const nextInput = sanitizeDisplayValue(
          isEnd ? event.data?.input : event.data?.input ?? event.data
        )
        if (hasMeaningfulValue(nextInput) || !hasMeaningfulValue(item.input)) {
          item.input = nextInput
        }
        if (isEnd) {
          item.output = mergeOutput(item.output, output)
          item.endedAt = timestamp
          item.durationMs = Math.max(0, item.endedAt - item.startedAt)
          if (failed) item.errors.push(output.error || 'Tool execution failed')
        }
        item.tool = {
          name: event.tool_name || item.tool?.name || '',
          uid: event.tool_uid || item.tool?.uid || '',
          type: item.tool?.type || 'tool',
        }
        item.rawEventIndexes.push(rawEventIndex)
      }
    }

    if (event.event === 'on_chat_model_start') {
      const key = modelExecutionKey(event)
      const parentId = nodeExecutionKey(event)
      const item = ensureItem(state, key, { kind: 'model', nodeClass: 'LLMCall' })
      if (item) {
        const wasTerminal = isTerminalItemStatus(item.status)
        applyCommonMetadata(item, event)
        item.kind = 'model'
        item.name = event.node_llm_name || event.llm_model_name || 'Model call'
        item.parentId = item.parentId || parentId || null
        if (!wasTerminal) item.status = 'running'
        item.startedAt = item.startedAt || timestamp
        item.input = sanitizeDisplayValue(event.data)
        item.messages = Array.isArray(event.data) ? sanitizeDisplayValue(event.data) : []
        item.model = {
          uid: event.llm_model_uid || '',
          name: event.node_llm_name || event.llm_model_name || '',
          role: event.model_role || '',
          attempt: event.attempt_index ?? null,
          maxAttempts: event.max_attempts ?? null,
        }
        item.rawEventIndexes.push(rawEventIndex)
        if (!wasTerminal) activateAnswerSource(state, event, key)
      }
    }

    if (event.event === 'on_chat_model_stream') {
      const key = modelExecutionKey(event)
      const item = ensureItem(state, key, { kind: 'model', nodeClass: 'LLMCall' })
      if (item) {
        const wasTerminal = isTerminalItemStatus(item.status)
        applyCommonMetadata(item, event)
        item.kind = 'model'
        item.name = item.name === 'Unknown node'
          ? event.node_llm_name || event.llm_model_name || 'Model call'
          : item.name
        item.parentId = item.parentId || nodeExecutionKey(event) || null
        if (!wasTerminal) item.status = 'running'
        item.startedAt = item.startedAt || timestamp
        const streamData = sanitizeDisplayValue(event.data)
        const text = typeof event.data === 'string' ? event.data : ''
        const streamType = event.type || 'chunk'
        if (!wasTerminal && (text || hasMeaningfulValue(streamData))) {
          if (streamType === 'reasoning') item.stream.reasoning += text
          if (streamType === 'chunk') item.stream.content += text
          if (streamType === 'tool_calls') item.stream.toolCalls.push(cloneValue(streamData))
          item.stream.chunks.push({
            type: streamType,
            text,
            data: cloneValue(streamData),
            timestamp,
          })
        }
        item.rawEventIndexes.push(rawEventIndex)
        if (!wasTerminal && activateAnswerSource(state, event, key)) {
          if (streamType === 'reasoning' && text) state.answer.reasoning += text
          if (streamType === 'chunk' && text) state.answer.content += text
        }
      }
    }

    if (event.event === 'on_chat_model_end') {
      rememberToolCallParents(state, event)
      const key = modelExecutionKey(event)
      const item = ensureItem(state, key, { kind: 'model', nodeClass: 'LLMCall' })
      if (item) {
        applyCommonMetadata(item, event)
        item.kind = 'model'
        item.name = item.name === 'Unknown node'
          ? event.node_llm_name || event.llm_model_name || 'Model call'
          : item.name
        item.parentId = item.parentId || nodeExecutionKey(event) || null
        const wasTerminal = isTerminalItemStatus(item.status)
        if (!wasTerminal) {
          item.status = 'success'
          item.endedAt = timestamp
          item.startedAt = item.startedAt || timestamp
          item.durationMs = Math.max(0, item.endedAt - item.startedAt)
          item.output = event.type === 'tool_calls'
            ? sanitizeDisplayValue(event.data)
            : sanitizeDisplayValue(event.output ?? event.data)
          if (event.reasoning_content && !item.stream.reasoning) {
            item.stream.reasoning = event.reasoning_content
          }
          if (event.type !== 'tool_calls' && !item.stream.content) {
            item.stream.content = answerTextFromOutput(item.output) || String(item.output || '')
          }
        }
        item.rawEventIndexes.push(rawEventIndex)
        if (!wasTerminal && isTopLevelModelEvent(state, event) && !isTerminalRunStatus(state.run.status)) {
          state.answer.isStreaming = false
          state.primaryNodeId = nodeExecutionKey(event)
          state.answer.sourceNodeId = state.primaryNodeId
          state.answer.sourceModelCallId = key
          if (event.type !== 'tool_calls') {
            const finalText = answerTextFromOutput(item.output) || String(item.output || '')
            if (finalText) state.answer.content = finalText
            if (item.stream.reasoning) state.answer.reasoning = item.stream.reasoning
          }
        }
      }
    }

    if (event.event === 'on_chat_model_error') {
      const key = modelExecutionKey(event)
      const item = ensureItem(state, key, { kind: 'model', nodeClass: 'LLMCall' })
      if (item) {
        applyCommonMetadata(item, event)
        item.kind = 'model'
        item.name = item.name === 'Unknown node'
          ? event.node_llm_name || event.llm_model_name || 'Model call'
          : item.name
        item.parentId = item.parentId || nodeExecutionKey(event) || null
        item.status = 'error'
        item.startedAt = item.startedAt || timestamp
        item.endedAt = timestamp
        item.durationMs = Math.max(0, item.endedAt - item.startedAt)
        const message = sanitizeDisplayValue(event.error_msg || event.data || 'Model call failed')
        item.errors.push(message)
        item.output = { error: message }
        item.rawEventIndexes.push(rawEventIndex)
        if (isTopLevelModelEvent(state, event) && !isTerminalRunStatus(state.run.status)) {
          state.answer.isStreaming = false
        }
      }
    }

    if (event.event === 'on_hitl_waiting') {
      const key = nodeExecutionKey(event)
      const item = ensureItem(state, key, { nodeClass: 'HITLNode' })
      if (item) {
        applyCommonMetadata(item, event)
        item.kind = 'node'
        item.name = event.node_name || item.name
        item.nodeClass = 'HITLNode'
        item.parentId = item.parentId || resolveChainParent(state, event)
        item.startedAt = item.startedAt || timestamp
        item.status = 'waiting'
        item.input = mergeOutput(item.input, sanitizeDisplayValue(event.hitl_config))
        item.rawEventIndexes.push(rawEventIndex)
      }
    }

    if (event.event === 'on_hitl_responded') {
      const item = findHitlItem(state, event)
      if (item) {
        item.status = 'success'
        item.endedAt = timestamp
        item.durationMs = Math.max(0, timestamp - (item.startedAt || timestamp))
        item.output = sanitizeDisplayValue({
          user_response: event.user_response,
          wait_duration: event.wait_duration,
        })
        item.rawEventIndexes.push(rawEventIndex)
      }
    }

    if (['on_hitl_timeout', 'on_hitl_interrupted', 'on_hitl_cancelled', 'on_hitl_canceled'].includes(event.event)) {
      const item = findHitlItem(state, event)
      if (item) {
        const isTimeout = event.event === 'on_hitl_timeout'
        const message = event.error_msg || event.message || (isTimeout ? 'HITL input timed out' : 'HITL input interrupted')
        item.status = isTimeout ? 'error' : 'cancelled'
        item.endedAt = timestamp
        item.durationMs = Math.max(0, timestamp - (item.startedAt || timestamp))
        item.output = { error: message }
        if (!item.errors.includes(message)) item.errors.push(message)
        item.rawEventIndexes.push(rawEventIndex)
      }
    }

    if (event.event === 'interrupte' && !isTerminalRunStatus(state.run.status)) {
      state.run.status = 'waiting'
      state.run.interrupt = sanitizeDisplayValue(event.data)
      state.run.requestId = event.__request_id || state.run.requestId
      state.answer.isStreaming = false
      const item = findHitlItem(state, event, ['running'])
      if (item) {
        item.status = 'waiting'
        item.requestId = event.__request_id || item.requestId
        item.input = mergeOutput(item.input, sanitizeDisplayValue(event.data))
        item.rawEventIndexes.push(rawEventIndex)
      }
    }

    if (event.event === 'workflow_task_end' && !isTerminalRunStatus(state.run.status)) {
      state.run.status = 'success'
      state.run.endedAt = timestamp
      state.run.interrupt = null
      state.answer.isStreaming = false
      const finalOutput = extractFinalOutput(event)
      if (hasMeaningfulValue(finalOutput)) {
        state.finalOutput = sanitizeDisplayValue(finalOutput)
        const finalText = answerTextFromOutput(finalOutput)
        if (finalText) state.answer.content = finalText
      }
    }

    if (event.event === 'workflow_task_exception') {
      const message = event.error_msg || event.data || 'Workflow execution failed'
      if (!isTerminalRunStatus(state.run.status)) {
        state.run.status = 'error'
        state.run.endedAt = timestamp
        state.run.error = message
        state.run.interrupt = null
        state.answer.isStreaming = false
        finishEventNode(state, event, timestamp, rawEventIndex, 'error', message)
      }
    }

    if (event.event === 'workflow_task_cancelled') {
      const message = event.error_msg || 'Workflow execution cancelled'
      if (!isTerminalRunStatus(state.run.status)) {
        state.run.status = 'cancelled'
        state.run.endedAt = timestamp
        state.run.error = message
        state.run.interrupt = null
        state.answer.isStreaming = false
        finishEventNode(state, event, timestamp, rawEventIndex, 'cancelled', message)
      }
    }

    return state
  }

  function cloneItem(item) {
    return {
      ...cloneValue(item),
      children: [],
      childIds: [],
      orphan: false,
      orphanParentId: null,
    }
  }

  function buildTree(state) {
    const index = {}
    state.order.forEach((key) => {
      if (state.items[key]) index[key] = cloneItem(state.items[key])
    })

    const roots = []
    state.order.forEach((key) => {
      const item = index[key]
      if (!item) return
      const parent = item.parentId ? index[item.parentId] : null
      if (parent) {
        parent.children.push(item)
        parent.childIds.push(item.id)
      } else {
        if (item.parentId) {
          item.orphan = true
          item.orphanParentId = item.parentId
        }
        roots.push(item)
      }
    })

    function classify(node) {
      node.children.forEach(classify)
      if (node.kind === 'tool' && node.tool) {
        const hasWorkflowChildren = node.children.some((child) => child.kind === 'node')
        node.tool.type = hasWorkflowChildren ? 'workflow' : 'tool'
      }
    }
    roots.forEach(classify)

    return { roots, index }
  }

  function buildRenderData(state) {
    const { roots, index } = buildTree(state)
    const tools = state.order
      .map((key) => index[key])
      .filter((item) => item?.kind === 'tool')
    const models = state.order
      .map((key) => index[key])
      .filter((item) => item?.kind === 'model')
    const workflowViews = {}

    tools.forEach((tool) => {
      if (tool.tool?.type !== 'workflow') return
      const nodeIds = []
      const edges = []
      const visit = (node) => {
        if (node.kind === 'node') nodeIds.push(node.id)
        node.children.forEach((child) => {
          if (node.kind === 'node' && child.kind === 'node') {
            edges.push({ from: node.id, to: child.id, kind: 'contains' })
          }
          visit(child)
        })
      }
      tool.children.forEach(visit)
      workflowViews[tool.id] = {
        toolId: tool.id,
        status: tool.status,
        rootNodeIds: tool.children
          .filter((child) => child.kind === 'node')
          .map((child) => child.id),
        nodeIds,
        edges,
      }
    })

    return {
      schemaVersion: SCHEMA_VERSION,
      revision: state.sequence,
      run: cloneValue(state.run),
      answer: cloneValue(state.answer),
      finalOutput: cloneValue(state.finalOutput),
      roots,
      index,
      tools,
      models,
      workflowViews,
      events: cloneValue(state.events),
      diagnostics: {
        orphans: Object.values(index)
          .filter((item) => item.orphan)
          .map((item) => ({ id: item.id, expectedParentId: item.orphanParentId })),
      },
      stats: {
        eventCount: state.events.length,
        nodeCount: state.order.length,
        toolCount: tools.length,
        modelCallCount: models.length,
        orphanCount: Object.values(index).filter((item) => item.orphan).length,
      },
    }
  }

  function createWorkflowRenderer() {
    let state = createState()
    return {
      consume(event, receivedAt) {
        consumeEvent(state, event, receivedAt)
        return buildRenderData(state)
      },
      getData() {
        return buildRenderData(state)
      },
      reset() {
        state = createState()
        return buildRenderData(state)
      },
      markIncomplete() {
        if (state.run.status === 'running') {
          state.run.status = 'incomplete'
          state.answer.isStreaming = false
        }
        return buildRenderData(state)
      },
    }
  }

  function reduceWorkflowEvents(events) {
    const renderer = createWorkflowRenderer()
    for (const event of events || []) renderer.consume(event)
    return renderer.getData()
  }

  function parseSseBlock(block) {
    const dataLines = block
      .split(/\r?\n/)
      .filter((line) => line.startsWith('data:'))
      .map((line) => line.slice(5).trimStart())
    if (!dataLines.length) return null
    const payload = dataLines.join('\n').trim()
    if (!payload || payload === '[DONE]') return null
    return JSON.parse(payload)
  }

  function takeSseBlock(buffer) {
    const lfIndex = buffer.indexOf('\n\n')
    const crlfIndex = buffer.indexOf('\r\n\r\n')
    let index = -1
    let separatorLength = 0
    if (lfIndex !== -1 && (crlfIndex === -1 || lfIndex < crlfIndex)) {
      index = lfIndex
      separatorLength = 2
    } else if (crlfIndex !== -1) {
      index = crlfIndex
      separatorLength = 4
    }
    if (index === -1) return null
    return {
      block: buffer.slice(0, index),
      rest: buffer.slice(index + separatorLength),
    }
  }

  async function readSseBody(body, onEvent) {
    const reader = body.getReader()
    const decoder = new TextDecoder('utf-8')
    let buffer = ''
    while (true) {
      const { done, value } = await reader.read()
      buffer += decoder.decode(value || new Uint8Array(), { stream: !done })
      let extracted
      while ((extracted = takeSseBlock(buffer))) {
        buffer = extracted.rest
        const event = parseSseBlock(extracted.block)
        if (event) await onEvent(event)
      }
      if (done) break
    }
    if (buffer.trim()) {
      const event = parseSseBlock(buffer)
      if (event) await onEvent(event)
    }
  }

  async function parseErrorResponse(response) {
    const text = await response.text()
    let payload = text
    try {
      payload = JSON.parse(text)
    } catch (_error) {
      // Keep the plain text payload.
    }
    const message = isObject(payload)
      ? payload.msg || payload.message || payload.detail || JSON.stringify(payload)
      : text || `HTTP ${response.status}`
    throw new WorkflowStreamError(message, {
      status: response.status,
      payload,
    })
  }

  async function runWorkflowStream(options = {}) {
    const {
      endpoint,
      url,
      apiKey,
      input = {},
      headers = {},
      onEvent,
      onUpdate,
      signal,
      renderer = createWorkflowRenderer(),
      fetchImpl = typeof fetch === 'function' ? fetch.bind(globalThis) : null,
    } = options
    const requestUrl = endpoint || url
    if (!requestUrl) throw new WorkflowStreamError('endpoint is required')
    if (!fetchImpl) throw new WorkflowStreamError('fetch is not available')
    if (!renderer || typeof renderer.consume !== 'function' || typeof renderer.getData !== 'function') {
      throw new WorkflowStreamError('renderer must be created by createWorkflowRenderer()')
    }

    const requestHeaders = {
      Accept: 'text/event-stream',
      'Content-Type': 'application/json',
      ...headers,
    }
    if (apiKey) requestHeaders['X-API-Key'] = apiKey

    const response = await fetchImpl(requestUrl, {
      method: 'POST',
      headers: requestHeaders,
      body: JSON.stringify({
        ...input,
        __streaming: true,
        is_app_uid: true,
      }),
      signal,
    })

    if (!response.ok) await parseErrorResponse(response)
    const contentType = response.headers.get('content-type') || ''
    if (!contentType.includes('text/event-stream')) await parseErrorResponse(response)
    if (!response.body) throw new WorkflowStreamError('Streaming response body is unavailable')

    await readSseBody(response.body, async (event) => {
      const data = renderer.consume(event)
      if (onEvent) await onEvent(event, data)
      if (onUpdate) await onUpdate(data, event)
    })

    const result = renderer.getData()
    if (!TERMINAL_EVENTS.has(result.events.at(-1)?.event) && result.run.status === 'running') {
      return typeof renderer.markIncomplete === 'function'
        ? renderer.markIncomplete()
        : { ...result, run: { ...result.run, status: 'incomplete' } }
    }
    return result
  }

  function continueEndpoint(endpoint) {
    if (!endpoint || !endpoint.includes('/app/run/')) {
      throw new WorkflowStreamError('continue endpoint requires an /app/run/{uid} URL')
    }
    return endpoint.replace('/app/run/', '/app/run_continue/')
  }

  async function continueWorkflowStream(options = {}) {
    const {
      endpoint,
      url,
      requestId,
      responses = [],
      input = {},
      renderer,
      ...rest
    } = options
    if (!requestId) throw new WorkflowStreamError('requestId is required')
    if (!renderer) {
      throw new WorkflowStreamError('renderer is required to preserve the pre-interrupt trace')
    }
    return runWorkflowStream({
      ...rest,
      endpoint: continueEndpoint(endpoint || url),
      input: {
        ...input,
        __request_id: requestId,
        data: responses,
      },
      renderer,
    })
  }

  return {
    SCHEMA_VERSION,
    WorkflowStreamError,
    continueEndpoint,
    continueWorkflowStream,
    createWorkflowRenderer,
    reduceWorkflowEvents,
    runWorkflowStream,
    sanitizeDisplayValue,
  }
})
