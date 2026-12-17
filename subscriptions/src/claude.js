// Claude's streaming protocol can carry system instructions without putting
// them on the Windows command line. Wait for initialize before sending a turn.
function claudePromptStream() {
 let pending = '', result, confirm;
 const initialized = new Promise(resolve => { confirm = resolve; });
 function read(chunk) {
  pending += chunk;
  let end;
  while ((end = pending.indexOf('\n')) >= 0) {
   const line = pending.slice(0, end).trim();
   pending = pending.slice(end + 1);
   if (!line) continue;
   if (line.length > 8000000) throw new Error('Claude protocol message exceeded limit');
   const message = JSON.parse(line);
   if (message.type === 'control_response' && message.response?.request_id === 'buzz-init') {
    confirm(message.response.subtype === 'success');
   }
   if (message.type === 'result') result = message;
  }
  if (pending.length > 8000000) throw new Error('Claude protocol message exceeded limit');
 }
 return { read, initialized, result: () => result };
}

// Owner access (the agent's Settings, "Your private chats with it"). A turn widens only when the
// agent's own owner wrote the message that woke it, as a mention, AND the conversation's only
// members are the owner and this agent (a 1:1 DM, or a Solo chat with just this agent), so no
// one else's messages are in its context. Any other turn, and any turn where either can't be
// told, gets the plugin's usual flags. Widened turns keep their own Claude session and their own
// working folder. This keeps owner data from leaking by accident; it is not a security boundary.
const CLAUDE_TOOLS='Read,Glob,Grep,Bash,Edit,Write,WebFetch,WebSearch,mcp__buzz';
const OWNER_TURN_BLOCKED='mcp__buzz__mem_set,mcp__buzz__self_handoff';
function ownerTurn(delivery){
 const trigger=delivery?.trigger,owner=delivery?.agent?.owner,author=trigger?.event?.pubkey;
 return trigger?.type==='mention'&&typeof owner==='string'&&owner!==''&&author===owner;
}
function ownerAccessWanted(config){
 return config?.claudeConnectors===true||['own','full'].includes(config?.claudePermissions);
}
// The conversation's members, read with the agent's own member_list tool: true only when every
// line is a member key and they are exactly the owner, or the owner and this agent.
async function onlyOwnerHere(delivery,conversation){
 try{
  const owner=delivery?.agent?.owner,self=delivery?.agent?.pubkey;
  if(typeof owner!=='string'||!owner||typeof conversation?.channel!=='string'||!conversation.channel)return false;
  const handler=kit.tools(delivery.agent,conversation,{read:async()=>{throw new Error('No files here.');}});
  const response=await handler({jsonrpc:'2.0',id:1,method:'tools/call',params:{name:'member_list',arguments:{channel:conversation.channel,limit:5}}});
  const result=response?.result;
  if(!result||result.isError||!Array.isArray(result.content))return false;
  const text=result.content.find(part=>part?.type==='text')?.text;
  return membersOnlyOwner(text,owner,self);
 }catch{return false;}
}
function membersOnlyOwner(text,owner,self){
 if(typeof text!=='string')return false;
 const lines=text.split('\n').filter(line=>line.trim());
 if(!lines.length)return false;
 const keys=lines.map(line=>/^([0-9a-f]{64})(?:\s|$)/.exec(line)?.[1]);
 if(keys.some(key=>!key))return false;
 return keys.includes(owner)&&keys.every(key=>key===owner||(typeof self==='string'&&self!==''&&key===self));
}
function claudeAccess(delivery,privateChat){
 const config=delivery?.config,mine=ownerTurn(delivery)&&privateChat===true;
 const connectors=mine&&config?.claudeConnectors===true;
 const permissions=mine&&['own','full'].includes(config?.claudePermissions)?config.claudePermissions:'buzz';
 return {connectors,permissions,widened:connectors||permissions!=='buzz'};
}
function claudeAccessArgs(access,mcpConfig){
 const args=[];
 if(access.permissions==='full')args.push('--permission-mode','bypassPermissions');
 else if(access.permissions==='own')args.push('--allowedTools','mcp__buzz');
 else args.push('--permission-mode','dontAsk','--tools','default','--allowedTools',CLAUDE_TOOLS);
 if(!access.connectors)args.push('--strict-mcp-config');
 // A widened turn can't save to the agent's Buzz memory (it goes into every turn's system
 // prompt) or hand itself off to another conversation, so its data stays in this chat.
 if(access.widened)args.push('--disallowedTools',OWNER_TURN_BLOCKED);
 args.push('--mcp-config',mcpConfig);
 return args;
}
register(async(delivery,conversation,runtime,settings)=>{
 if(disposed||delivery.signal.aborted||!delivery.current())return;
 const privateChat=ownerTurn(delivery)&&ownerAccessWanted(delivery.config)&&await onlyOwnerHere(delivery,conversation);
 if(disposed||delivery.signal.aborted||!delivery.current())return;
 const access=claudeAccess(delivery,privateChat),slot=access.widened?conversation.key+'\u0000owner':conversation.key;
 let c,process,closing,consumed=false,stopped=false;
 const close=()=>closing??=process?.kill();
 const stop=async()=>{stopped=true;await close();};
 delivery.signal.addEventListener('abort',stop,{once:true});delivery.interruptible?.(stop);
 try{
  c=await context(delivery,conversation,runtime,settings,access.widened?{slot,folder:'-owner'}:{});
  if(stopped||disposed||delivery.signal.aborted||!delivery.current())return;
  const model=delivery.model||delivery.config?.model||spec.defaultModel,effort=delivery.effort||delivery.config?.effort;
  const stream = windows && c.system.length > 24000 ? claudePromptStream() : null;
  const promptArgs = stream
   ? ['--input-format','stream-json','--output-format','stream-json','--verbose','--system-prompt-snapshot','off']
   : ['--output-format','json','--system-prompt',c.system];
  const args=['-p',...promptArgs,...claudeAccessArgs(access,JSON.stringify({mcpServers:{buzz:{type:'http',url:c.server.url,headers:Object.fromEntries(c.server.headers.map(h=>[h.name,h.value]))}}})),'--model',model];
  if(effort)args.push('--effort',effort);if(c.previous)args.push('--resume',c.previous.id);
  let stdout='', protocolError=false;
  process=await spawn(args,{cwd:c.cwd,onStdout:chunk=>{
   if(!stream){stdout+=chunk;if(stdout.length>8000000)void stop();return;}
   try{stream.read(chunk);}catch{protocolError=true;void close();}
  }});
  if(stopped||disposed||delivery.signal.aborted||!delivery.current()){await stop();return;}
  let input=c.prompt.text;
  if(stream){
   const frame={type:'control_request',request_id:'buzz-init',request:{subtype:'initialize',systemPrompt:c.system}};
   await process.write(JSON.stringify(frame)+'\n');
   let timer;
   try{
    const initialized=await Promise.race([stream.initialized,process.exited.then(()=>false),
     new Promise(resolve=>{timer=setTimeout(()=>resolve(false),30000);})]);
    if(stopped||disposed||delivery.signal.aborted||!delivery.current())return;
    if(!initialized||protocolError)throw new Error('Claude could not initialize the Buzz system instructions.');
   }finally{clearTimeout(timer);}
   input=JSON.stringify({type:'user',session_id:'',parent_tool_use_id:null,message:{role:'user',content:c.prompt.text}})+'\n';
  }
  delivery.acknowledged?.();await process.end(input);consumed=true;
  const code=await process.exited;if(stopped)return;if(code!==0||protocolError)throw new Error(access.widened?'Claude could not finish with your private-chat access. Full access can be turned off by your Claude settings; check them, or your subscription connection in Settings.':'Claude could not finish. Check your subscription connection in Settings.');
  const result=stream?stream.result():JSON.parse(stdout);if(!result||result.is_error||!result.session_id)throw new Error('Claude did not complete successfully.');
  usageStore.record(delivery.agent, spec.provider, result.usage);
  if (!delivery.signal.aborted && delivery.current()) c.remember(result.session_id);
  if(!c.finalSent()&&delivery.current()&&!delivery.signal.aborted&&result.result?.trim())await kit.reply(delivery.agent,conversation,result.result);
 }catch(error){runtime.sessions.delete(slot);if(!stopped)throw error;}
 finally{delivery.signal.removeEventListener('abort',stop);if(stopped)runtime.sessions.delete(slot);if(c&&!consumed)c.prompt.restore();try{await close();}finally{await c?.server.close();}}
});
