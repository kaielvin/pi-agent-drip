// lib-consumer.js
//
// Client-side library: parses a reconstructed JSONL character stream
// (as produced by lib-producer) character by character, emitting
// structured data events.
//
// NO JSON.parse. NO JSON.stringify. Anywhere. Zero.
// Pure character-level state machine.
//
// Usage:
//   const consumer = createConsumer(emitFn)
//   consumer.feed(character)     // feed one char at a time
//   consumer.feedChunk(string)   // feed a chunk (calls feed per char)
//   consumer.end()               // signal end of stream
//
// emitFn receives event objects. Event types:
//
//   { type: 'user_start' }
//   { type: 'user_text', text: '...' }           // incremental chars
//   { type: 'user_end' }
//
//   { type: 'assistant_start' }
//   { type: 'thinking_start' }
//   { type: 'thinking_delta', text: '...' }       // incremental chars
//   { type: 'thinking_end' }
//   { type: 'text_start' }
//   { type: 'text_delta', text: '...' }           // incremental chars
//   { type: 'text_end' }
//   (tool_call_start/args_delta/end moved below)
//   { type: 'assistant_end', usage: { input, output, cacheRead, cacheWrite, totalTokens, cost: { input, output, cacheRead, cacheWrite, total } } | null, stopReason: string | null, errorMessage: string | null }
//
//   { type: 'tool_call_start', name: '...', id: '...' }  // id = toolCallId
//   { type: 'tool_call_args_delta', text: '...' }
//   { type: 'tool_call_end' }
//   { type: 'tool_execution_start', toolCallId: '...', toolName: '...' }
//   { type: 'tool_result_start', toolCallId: '...', toolName: '...', replace: true|undefined }
//   { type: 'tool_result_delta', text: '...' }    // incremental decoded text
//   { type: 'tool_result_error', isError: true|false }
//   { type: 'tool_result_end', final: true|undefined }
//
//   { type: 'pi_status', running: true|false, code: N|undefined, signal: '...'|undefined }
//
//   { type: 'done' }

function createConsumer(emit) {
  let mode = 'none';
  let headerPrinted = false;

  let depth = 0;
  let inString = false;
  let pendingEscape = false;
  let inKey = false;
  let inValue = false;
  let afterColon = false;
  let keyBuf = '';
  let valueBuf = '';
  let lastKey = '';
  let blockType = '';

  let numBuf = '';
  let inNumValue = false;

  let lineRole = '';
  let lineType = '';

  let usageBuf = {};
  let inUsage = false;
  let inCost = false;

  let toolArgsDepth = 0;

  let pendingToolCallId = '';
  let pendingToolCallIdEmit = '';
  let toolResultStarted = false;
  let inUserMessage = false;
  let lineTimestamp = '';
  let lineStopReason = '';
  let lineErrorMessage = '';
  let lineFinal = false;
  let lineReplace = false;

  function endCurrentMode() {
    if (mode === 'thinking') {
      emit({ type: 'thinking_end' });
    } else if (mode === 'text') {
      emit({ type: 'text_end' });
    } else if (mode === 'toolcall_args') {
      emit({ type: 'tool_call_end' });
    } else if (mode === 'toolresult_text') {
      emit({ type: 'tool_result_end' });
      mode = 'none';
      return;
    }
    mode = 'none';
  }

  function emitChar(ch) {
    if (mode === 'thinking') emit({ type: 'thinking_delta', text: ch });
    else if (mode === 'text') emit({ type: 'text_delta', text: ch });
    else if (mode === 'toolcall_args') emit({ type: 'tool_call_args_delta', text: ch });
    else if (mode === 'toolresult_text') emit({ type: 'tool_result_delta', text: ch });
    else if (mode === 'user_text') emit({ type: 'user_text', text: ch });
  }

  let metaBuf = {};

  function onKeyValue(key, value) {
    if (key === 'type' && depth <= 2) {
      if (value === 'message') lineType = 'message';
      else if (value === 'stream_start') lineType = 'stream_start';
      else if (value === 'session') lineType = 'session';
      else if (value === 'model_change') lineType = 'model_change';
      else if (value === 'thinking_level_change') lineType = 'thinking_level_change';
      else if (value === 'tool_execution_start') lineType = 'tool_execution_start';
      else if (value === 'pi_status') lineType = 'pi_status';
    }

    if (lineType === 'stream_start' || lineType === 'session' || lineType === 'model_change' || lineType === 'thinking_level_change' || lineType === 'tool_execution_start' || lineType === 'pi_status') {
      metaBuf[key] = value;
    }

    if (key === 'timestamp' && lineType === 'message') {
      lineTimestamp = value;
    }

    if (key === 'stopReason' && lineRole === 'assistant') {
      lineStopReason = value;
    }
    if (key === 'errorMessage' && lineRole === 'assistant') {
      lineErrorMessage = value;
    }

    if (key === 'type') {
      if (value === 'thinking') blockType = 'thinking';
      else if (value === 'text' && lineRole === 'assistant') blockType = 'text';
      else if (value === 'toolCall') blockType = 'toolCall';
    }

    if (key === 'role') {
      lineRole = value;
      if (value === 'assistant') {
        if (!headerPrinted) {
          emit({ type: 'assistant_start', timestamp: lineTimestamp });
        }
        headerPrinted = true;
      }
      else if (value === 'user') {
        endCurrentMode();
        headerPrinted = false;
        inUserMessage = true;
        emit({ type: 'user_start', timestamp: lineTimestamp });
        mode = 'user_pending';
      }
      else if (value === 'toolResult') {
        // toolCallId and toolName will come via later keys
      }
    }

    if (key === 'id' && blockType === 'toolCall') {
      pendingToolCallIdEmit = value;
    }

    if (key === 'name' && blockType === 'toolCall') {
      endCurrentMode();
      emit({ type: 'tool_call_start', name: value, id: pendingToolCallIdEmit });
      pendingToolCallIdEmit = '';
    }

    if (key === 'toolCallId' && lineRole === 'toolResult') {
      pendingToolCallId = value;
    }

    if (key === 'replace' && value === 'true' && lineRole === 'toolResult') {
      lineReplace = true;
    }

    if (key === 'toolName' && lineRole === 'toolResult') {
      toolResultStarted = true;
      emit({ type: 'tool_result_start', toolCallId: pendingToolCallId, toolName: value, timestamp: lineTimestamp, replace: lineReplace || undefined });
      pendingToolCallId = '';
    }

    if (key === 'final' && value === 'true' && lineRole === 'toolResult') {
      lineFinal = true;
    }

    if (key === 'isError' && lineRole === 'toolResult') {
      emit({ type: 'tool_result_error', isError: value === 'true' });
    }
  }

  function onStringStart(key) {
    if (key === 'thinking' && blockType === 'thinking' && headerPrinted) {
      endCurrentMode();
      emit({ type: 'thinking_start' });
      mode = 'thinking';
    }
    if (key === 'text' && blockType === 'text' && headerPrinted) {
      endCurrentMode();
      emit({ type: 'text_start' });
      mode = 'text';
    }
    if (key === 'text' && lineRole === 'user' && lineType === 'message') {
      mode = 'user_text';
    }
    if (key === 'text' && lineRole === 'toolResult') {
      mode = 'toolresult_text';
    }
  }

  function onNumValue(key, numStr) {
    if (key === 'timestamp' && lineType === 'message') {
      lineTimestamp = numStr;
    }
    if (inUsage) {
      const prefix = inCost ? 'cost_' : '';
      usageBuf[prefix + key] = numStr;
    }
    if (lineType === 'pi_status') {
      metaBuf[key] = numStr;
    }
  }

  function onLineEnd() {
    if (inUserMessage) {
      emit({ type: 'user_end', timestamp: lineTimestamp });
      inUserMessage = false;
      mode = 'none';
    }

    if (lineRole === 'assistant' && lineType === 'message') {
      const usage = usageBuf['output'] ? {
        input: Math.round(Number(usageBuf['input'] || 0)),
        output: Math.round(Number(usageBuf['output'] || 0)),
        cacheRead: Math.round(Number(usageBuf['cacheRead'] || 0)),
        cacheWrite: Math.round(Number(usageBuf['cacheWrite'] || 0)),
        totalTokens: Math.round(Number(usageBuf['totalTokens'] || 0)),
        cost: usageBuf['cost_total'] ? {
          input: Number(usageBuf['cost_input'] || 0),
          output: Number(usageBuf['cost_output'] || 0),
          cacheRead: Number(usageBuf['cost_cacheRead'] || 0),
          cacheWrite: Number(usageBuf['cost_cacheWrite'] || 0),
          total: Number(usageBuf['cost_total'] || 0),
        } : null,
      } : null;
      emit({ type: 'assistant_end', usage, stopReason: lineStopReason || null, errorMessage: lineErrorMessage || null, timestamp: lineTimestamp });
      headerPrinted = false;
      lineStopReason = '';
      lineErrorMessage = '';
    }

    if (lineRole === 'toolResult' && lineType === 'message') {
      emit({ type: 'tool_result_end', timestamp: lineTimestamp, final: lineFinal || undefined });
    }

    if (lineType === 'stream_start') {
      emit({ type: 'stream_start', id: metaBuf['id'] || '' });
    }

    if (lineType === 'session') {
      emit({ type: 'session', id: metaBuf['id'] || '', timestamp: metaBuf['timestamp'] || '', cwd: metaBuf['cwd'] || '' });
    }
    if (lineType === 'model_change') {
      emit({ type: 'model_change', provider: metaBuf['provider'] || '', modelId: metaBuf['modelId'] || '' });
    }
    if (lineType === 'thinking_level_change') {
      emit({ type: 'thinking_level_change', thinkingLevel: metaBuf['thinkingLevel'] || '' });
    }
    if (lineType === 'tool_execution_start') {
      emit({ type: 'tool_execution_start', toolCallId: metaBuf['toolCallId'] || '', toolName: metaBuf['toolName'] || '' });
    }
    if (lineType === 'pi_status') {
      emit({ type: 'pi_status', running: metaBuf['running'] === 'true', code: metaBuf['code'] !== undefined ? Number(metaBuf['code']) : undefined, signal: metaBuf['signal'] || undefined });
    }

    lineRole = '';
    lineType = '';
    blockType = '';
    lastKey = '';
    inUsage = false;
    inCost = false;
    usageBuf = {};
    metaBuf = {};
    toolResultStarted = false;
    pendingToolCallId = '';
    pendingToolCallIdEmit = '';
    inUserMessage = false;
    lineTimestamp = '';
    lineFinal = false;
    lineReplace = false;
  }

  function feed(ch) {
    if (ch === '\n' && !inString) {
      onLineEnd();
      depth = 0;
      afterColon = false;
      inNumValue = false;
      numBuf = '';
      return;
    }

    if (pendingEscape) {
      pendingEscape = false;
      let rendered = ch;
      if (ch === 'n') rendered = '\n';
      else if (ch === 't') rendered = '\t';
      else if (ch === 'r') rendered = '\r';

      if (inKey) keyBuf += rendered;
      if (inValue) {
        valueBuf += rendered;
        if (mode === 'thinking' || mode === 'text' || mode === 'toolcall_args' ||
            mode === 'toolresult_text' || mode === 'user_text') {
          emitChar(rendered);
        }
      }
      return;
    }

    if (ch === '\\' && inString) {
      pendingEscape = true;
      if (mode === 'toolcall_args' && !inKey) {
        emitChar(ch);
      }
      return;
    }

    if (inNumValue && (ch === ',' || ch === '}' || ch === ']' || ch === ' ')) {
      onNumValue(lastKey, numBuf);
      inNumValue = false;
      numBuf = '';
    }

    if (ch === '"') {
      if (!inString) {
        inString = true;
        if (afterColon) {
          inValue = true;
          valueBuf = '';
          afterColon = false;
          if (mode === 'toolcall_args') emitChar('"');
          onStringStart(lastKey);
        } else {
          inKey = true;
          keyBuf = '';
          if (mode === 'toolcall_args') emitChar('"');
        }
      } else {
        inString = false;
        if (mode === 'toolcall_args') emitChar('"');
        if (inKey) {
          lastKey = keyBuf;
          inKey = false;
          if (lastKey === 'usage') { inUsage = true; }
        }
        if (inValue) {
          onKeyValue(lastKey, valueBuf);
          if (lastKey === 'thinking' && mode === 'thinking') {
            endCurrentMode();
            blockType = '';
          }
          if (lastKey === 'text' && mode === 'text') {
            endCurrentMode();
            blockType = '';
          }
          if (lastKey === 'text' && mode === 'user_text') {
            mode = 'none';
          }
          if (lastKey === 'text' && mode === 'toolresult_text') {
            mode = 'none';
          }
          inValue = false;
        }
      }
      return;
    }

    if (inString) {
      if (inKey) {
        keyBuf += ch;
        if (mode === 'toolcall_args') emitChar(ch);
      }
      if (inValue) {
        valueBuf += ch;
        if (mode === 'thinking' || mode === 'text' || mode === 'toolcall_args' ||
            mode === 'toolresult_text' || mode === 'user_text') {
          emitChar(ch);
        }
      }
      return;
    }

    if (ch === ':') {
      afterColon = true;
      valueBuf = '';
      if (mode === 'toolcall_args') emitChar(ch);
      return;
    }

    if (ch === ',') {
      afterColon = false;
      if (mode === 'toolcall_args') emitChar(ch);
      return;
    }

    if (ch === '{') {
      depth++;
      if (inUsage && lastKey === 'cost') { inCost = true; }
      if (lastKey === 'arguments' && blockType === 'toolCall' && mode !== 'toolcall_args') {
        mode = 'toolcall_args';
        toolArgsDepth = depth;
        emitChar(ch);
      } else if (mode === 'toolcall_args') {
        emitChar(ch);
      }
      afterColon = false;
      return;
    }

    if (ch === '}') {
      depth--;
      if (mode === 'toolcall_args') {
        if (depth >= toolArgsDepth) {
          emitChar(ch);
        } else {
          endCurrentMode();
        }
      }
      return;
    }

    if (ch === '[') { depth++; afterColon = false; return; }
    if (ch === ']') { depth--; return; }

    if (afterColon && !inString && !valueBuf && (ch >= '0' && ch <= '9' || ch === '.' || ch === '-' || ch === 'e' || ch === 'E' || ch === '+')) {
      inNumValue = true;
      numBuf += ch;
      return;
    }

    if (afterColon && !inString && (ch === 't' || ch === 'r' || ch === 'u' || ch === 'e' || ch === 'f' || ch === 'a' || ch === 'l' || ch === 's')) {
      valueBuf += ch;
      if (valueBuf === 'true' || valueBuf === 'false') {
        onKeyValue(lastKey, valueBuf);
        valueBuf = '';
        afterColon = false;
      }
      return;
    }

    if (mode === 'toolcall_args' && !inString) {
      emitChar(ch);
    }
  }

  function feedChunk(str) {
    for (let i = 0; i < str.length; i++) {
      feed(str[i]);
    }
  }

  function end() {
    endCurrentMode();
    emit({ type: 'done' });
  }

  return { feed, feedChunk, end };
}

if (typeof module !== 'undefined' && module.exports) module.exports = { createConsumer };
