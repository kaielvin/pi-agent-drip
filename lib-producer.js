// lib-producer.js
//
// Server-side library: transforms Pi RPC JSONL events (parsed objects)
// into a reconstructed JSONL character stream.
//
// NO JSON.stringify anywhere. All output JSON is manually constructed.
//
// Usage:
//   const producer = createProducer(writeFn)
//   producer.emitStreamStart()                 // must be first output
//   producer.handleSessionLine(parsedLine)     // replay from JSONL file
//   producer.handleEvent(parsedEventObject)    // live Pi RPC events
//
// writeFn receives individual characters/short strings — the caller
// decides where they go (stdout, socket, buffer, etc.)

const crypto = require('crypto');

function createProducer(write) {
  function esc(s) {
    let out = '';
    for (let i = 0; i < s.length; i++) {
      const ch = s[i];
      if (ch === '"') out += '\\"';
      else if (ch === '\\') out += '\\\\';
      else if (ch === '\n') out += '\\n';
      else if (ch === '\r') out += '\\r';
      else if (ch === '\t') out += '\\t';
      else {
        const code = ch.charCodeAt(0);
        if (code < 0x20) {
          out += '\\u' + code.toString(16).padStart(4, '0');
        } else {
          out += ch;
        }
      }
    }
    return out;
  }

  function writeNum(n) {
    const s = '' + n;
    for (let i = 0; i < s.length; i++) write(s[i]);
  }

  function writeBool(b) {
    const s = b ? 'true' : 'false';
    for (let i = 0; i < s.length; i++) write(s[i]);
  }

  function writeStr(s) {
    write('"');
    const e = esc(s);
    for (let i = 0; i < e.length; i++) write(e[i]);
    write('"');
  }

  function writeUsage(u) {
    write('{"input":'); writeNum(u.input || 0);
    write(',"output":'); writeNum(u.output || 0);
    write(',"cacheRead":'); writeNum(u.cacheRead || 0);
    write(',"cacheWrite":'); writeNum(u.cacheWrite || 0);
    write(',"totalTokens":'); writeNum(u.totalTokens || 0);
    if (u.cost) {
      write(',"cost":{"input":'); writeNum(u.cost.input || 0);
      write(',"output":'); writeNum(u.cost.output || 0);
      write(',"cacheRead":'); writeNum(u.cost.cacheRead || 0);
      write(',"cacheWrite":'); writeNum(u.cost.cacheWrite || 0);
      write(',"total":'); writeNum(u.cost.total || 0);
      write('}');
    }
    write('}');
  }

  let firstContentBlock = true;
  let inAssistantMessage = false;
  let toolStreams = {};
  let openToolStreamId = null;

  function writeToolResult(id, toolName, text, isError, final, replace) {
    write('{"type":"message","message":{"role":"toolResult","toolCallId":');
    writeStr(id);
    if (replace) write(',"replace":true');
    write(',"toolName":');
    writeStr(toolName);
    write(',"content":[{"type":"text","text":');
    writeStr(text);
    write('}]');
    if (isError) write(',"isError":true');
    write(',"timestamp":');
    writeNum(Date.now());
    if (final) write(',"final":true');
    write('}}\n');
  }

  function emitStreamStart() {
    const id = crypto.randomBytes(8).toString('hex');
    write('{"type":"stream_start","id":');
    writeStr(id);
    write(',"timestamp":');
    writeNum(Date.now());
    write('}\n');
    return id;
  }

  function handleEvent(event) {
    const t = event.type;

    if (t === 'message_start' && event.message?.role === 'user') {
      const text = event.message.content?.[0]?.text || '';
      const ts = event.message.timestamp || Date.now();
      write('{"type":"message","message":{"role":"user","content":[{"type":"text","text":');
      writeStr(text);
      write('}],"timestamp":');
      writeNum(ts);
      write('}}\n');
    }

    else if (t === 'message_start' && event.message?.role === 'assistant') {
      inAssistantMessage = true;
      firstContentBlock = true;
      write('{"type":"message","message":{"role":"assistant","content":[');
    }

    else if (t === 'message_update' && event.assistantMessageEvent) {
      const ae = event.assistantMessageEvent;

      if (ae.type === 'thinking_start') {
        if (!firstContentBlock) write(',');
        firstContentBlock = false;
        write('{"type":"thinking","thinking":"');
      }
      else if (ae.type === 'thinking_delta' && ae.delta) {
        const e = esc(ae.delta);
        for (let i = 0; i < e.length; i++) write(e[i]);
      }
      else if (ae.type === 'thinking_end') {
        write('"}');
      }
      else if (ae.type === 'text_start') {
        if (!firstContentBlock) write(',');
        firstContentBlock = false;
        write('{"type":"text","text":"');
      }
      else if (ae.type === 'text_delta' && ae.delta) {
        const e = esc(ae.delta);
        for (let i = 0; i < e.length; i++) write(e[i]);
      }
      else if (ae.type === 'text_end') {
        write('"}');
      }
      else if (ae.type === 'toolcall_start') {
        if (!firstContentBlock) write(',');
        firstContentBlock = false;
        const tc = ae.partial?.content?.[ae.contentIndex] || {};
        write('{"type":"toolCall","id":');
        writeStr(tc.id || '');
        write(',"name":');
        writeStr(tc.name || '');
        write(',"arguments":');
      }
      else if (ae.type === 'toolcall_delta' && ae.delta) {
        for (let i = 0; i < ae.delta.length; i++) write(ae.delta[i]);
      }
      else if (ae.type === 'toolcall_end') {
        write('}');
      }
    }

    else if (t === 'message_end' && event.message?.role === 'assistant') {
      if (inAssistantMessage) {
        const m = event.message;
        write(']');
        if (m.model) { write(',"model":'); writeStr(m.model); }
        if (m.stopReason) { write(',"stopReason":'); writeStr(m.stopReason); }
        if (m.errorMessage) { write(',"errorMessage":'); writeStr(m.errorMessage); }
        if (m.timestamp) { write(',"timestamp":'); writeNum(m.timestamp); }
        if (m.usage) { write(',"usage":'); writeUsage(m.usage); }
        write('}}\n');
        inAssistantMessage = false;
      }
    }

    else if (t === 'tool_execution_start') {
      write('{"type":"tool_execution_start","toolCallId":');
      writeStr(event.toolCallId || '');
      write(',"toolName":');
      writeStr(event.toolName || '');
      write('}\n');
    }

    else if (t === 'tool_execution_update') {
      const text = event.partialResult?.content?.[0]?.text || '';
      const id = event.toolCallId || '';
      if (openToolStreamId !== id) {
        if (openToolStreamId) {
          write('"}],"timestamp":');
          writeNum(Date.now());
          write('}}\n');
        }
        if (!toolStreams[id]) {
          toolStreams[id] = { lastText: '', toolName: event.toolName || '' };
        }
        openToolStreamId = id;
        write('{"type":"message","message":{"role":"toolResult","toolCallId":');
        writeStr(id);
        write(',"toolName":');
        writeStr(event.toolName || '');
        write(',"content":[{"type":"text","text":"');
      }
      if (!toolStreams[id].truncated) {
        const last = toolStreams[id].lastText;
        if (text.startsWith(last)) {
          const newPart = text.slice(last.length);
          if (newPart) {
            const e = esc(newPart);
            for (let i = 0; i < e.length; i++) write(e[i]);
          }
          toolStreams[id].lastText = text;
        } else {
          toolStreams[id].truncated = true;
        }
      }
    }

    else if (t === 'tool_execution_end') {
      const text = event.result?.content?.filter(b => b.type === 'text').map(b => b.text).join('\n') || '';
      const id = event.toolCallId || '';
      const ts = toolStreams[id];

      if (openToolStreamId && openToolStreamId !== id) {
        write('"}],"timestamp":');
        writeNum(Date.now());
        write('}}\n');
        openToolStreamId = null;
      }

      if (ts) {
        const last = ts.lastText;
        const extends_ = text.startsWith(last);
        if (openToolStreamId === id) {
          if (extends_) {
            const remaining = text.slice(last.length);
            if (remaining) {
              const e = esc(remaining);
              for (let i = 0; i < e.length; i++) write(e[i]);
            }
            write('"}]');
            if (event.isError) write(',"isError":true');
            write(',"timestamp":');
            writeNum(Date.now());
            write(',"final":true}}\n');
          } else {
            write('"}],"timestamp":');
            writeNum(Date.now());
            write('}}\n');
            writeToolResult(id, ts.toolName, text, event.isError, true, true);
          }
          openToolStreamId = null;
        } else {
          if (extends_) {
            writeToolResult(id, ts.toolName, text.slice(last.length), event.isError, true, false);
          } else {
            writeToolResult(id, ts.toolName, text, event.isError, true, true);
          }
        }
        delete toolStreams[id];
      } else {
        writeToolResult(id, event.toolName || '', text, event.isError, true, false);
      }
    }
  }

  function writeContentBlock(block) {
    const bt = block.type;
    if (bt === 'thinking') {
      write('{"type":"thinking","thinking":');
      writeStr(block.thinking || '');
      write('}');
    } else if (bt === 'text') {
      write('{"type":"text","text":');
      writeStr(block.text || '');
      write('}');
    } else if (bt === 'toolCall') {
      write('{"type":"toolCall","id":');
      writeStr(block.id || '');
      write(',"name":');
      writeStr(block.name || '');
      write(',"arguments":');
      writeObj(block.arguments || {});
      write('}');
    }
  }

  function writeObj(obj) {
    if (obj === null || obj === undefined) { write('null'); return; }
    if (typeof obj === 'string') { writeStr(obj); return; }
    if (typeof obj === 'number') { writeNum(obj); return; }
    if (typeof obj === 'boolean') { writeBool(obj); return; }
    if (Array.isArray(obj)) {
      write('[');
      for (let i = 0; i < obj.length; i++) {
        if (i > 0) write(',');
        writeObj(obj[i]);
      }
      write(']');
      return;
    }
    const keys = Object.keys(obj);
    write('{');
    let first = true;
    for (const k of keys) {
      if (!first) write(',');
      first = false;
      writeStr(k);
      write(':');
      writeObj(obj[k]);
    }
    write('}');
  }

  function handleSessionLine(line) {
    const t = line.type;

    if (t === 'session') {
      write('{"type":"session"');
      if (line.version != null) { write(',"version":'); writeNum(line.version); }
      if (line.id) { write(',"id":'); writeStr(line.id); }
      if (line.timestamp) { write(',"timestamp":'); writeStr(line.timestamp); }
      if (line.cwd) { write(',"cwd":'); writeStr(line.cwd); }
      write('}\n');
      return;
    }

    if (t === 'model_change') {
      write('{"type":"model_change"');
      if (line.provider) { write(',"provider":'); writeStr(line.provider); }
      if (line.modelId) { write(',"modelId":'); writeStr(line.modelId); }
      write('}\n');
      return;
    }

    if (t === 'thinking_level_change') {
      write('{"type":"thinking_level_change"');
      if (line.thinkingLevel) { write(',"thinkingLevel":'); writeStr(line.thinkingLevel); }
      write('}\n');
      return;
    }

    if (t === 'message') {
      const m = line.message;
      if (!m) return;

      if (m.role === 'user') {
        const text = m.content?.[0]?.text || '';
        write('{"type":"message","message":{"role":"user","content":[{"type":"text","text":');
        writeStr(text);
        write('}],"timestamp":');
        writeNum(m.timestamp || 0);
        write('}}\n');
      }

      else if (m.role === 'assistant') {
        write('{"type":"message","message":{"role":"assistant","content":[');
        const content = m.content || [];
        for (let i = 0; i < content.length; i++) {
          if (i > 0) write(',');
          writeContentBlock(content[i]);
        }
        write(']');
        if (m.model) { write(',"model":'); writeStr(m.model); }
        if (m.stopReason) { write(',"stopReason":'); writeStr(m.stopReason); }
        if (m.errorMessage) { write(',"errorMessage":'); writeStr(m.errorMessage); }
        if (m.timestamp) { write(',"timestamp":'); writeNum(m.timestamp); }
        if (m.usage) { write(',"usage":'); writeUsage(m.usage); }
        write('}}\n');
      }

      else if (m.role === 'toolResult') {
        write('{"type":"message","message":{"role":"toolResult","toolCallId":');
        writeStr(m.toolCallId || '');
        write(',"toolName":');
        writeStr(m.toolName || '');
        write(',"content":[{"type":"text","text":');
        const text = m.content?.filter(b => b.type === 'text').map(b => b.text).join('\n') || '';
        writeStr(text);
        write('}]');
        if (m.isError) write(',"isError":true');
        write(',"timestamp":');
        writeNum(m.timestamp || 0);
        write(',"final":true}}\n');
      }
    }
  }

  return { emitStreamStart, handleEvent, handleSessionLine };
}

module.exports = { createProducer };
