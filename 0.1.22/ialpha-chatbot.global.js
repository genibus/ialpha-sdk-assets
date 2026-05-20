var IAlphaChatbot=(function(v){"use strict";var en=Object.defineProperty;var nn=(v,x,M)=>x in v?en(v,x,{enumerable:!0,configurable:!0,writable:!0,value:M}):v[x]=M;var A=(v,x,M)=>nn(v,typeof x!="symbol"?x+"":x,M);class x extends Error{constructor(t){super(t),this.name=new.target.name}}class M extends x{}class j extends x{constructor(e,n){super(e);A(this,"cause");this.cause=n}}class Lt extends j{}class B extends x{constructor(e,n,i){super(e);A(this,"status");A(this,"body");this.status=n,this.body=i}}class Rt extends B{}class Dt extends B{}const Bt="https://localhost:5001",Ot=3e4;class _t{constructor(t={}){A(this,"baseUrl");A(this,"fetchImpl");A(this,"timeoutMs");A(this,"headers");var e;if(this.baseUrl=Ft(t.baseUrl??Bt),this.fetchImpl=t.fetch??((e=globalThis.fetch)==null?void 0:e.bind(globalThis)),this.timeoutMs=t.timeoutMs??Ot,this.headers={...t.headers??{}},t.token&&(this.headers.Authorization=`Bearer ${t.token}`),t.apiKey&&(this.headers["x-api-key"]=t.apiKey),!this.fetchImpl)throw new Error("No fetch implementation found. Use Node.js 18+ or pass options.fetch.")}async postText(t,e,n={}){return(await this.request(t,e,n)).text()}async postStream(t,e,n={}){const i=await this.request(t,e,n);if(!i.body)throw new j("The API response did not include a readable stream.");return i.body}async request(t,e,n){const i=new AbortController,s=n.timeoutMs??this.timeoutMs;let r=!1;const a=setTimeout(()=>{r=!0,i.abort()},s),d=Nt(i.signal,n.signal);try{const c=await this.fetchImpl(new URL(t,this.baseUrl),{method:"POST",headers:{"content-type":"application/json",accept:"application/json, text/plain, text/event-stream",...this.headers},body:JSON.stringify(e),signal:d});return c.ok||await zt(c),c}catch(c){throw qt(c)?r?new Lt(`Request timed out after ${s}ms.`,c):c:c instanceof B?c:new j("Network request failed.",c)}finally{clearTimeout(a)}}}async function zt(o){const t=await o.text().catch(()=>{}),e=`iAlpha API error ${o.status}${t?`: ${t}`:""}`;throw o.status===401||o.status===403?new Rt(e,o.status,t):o.status===429?new Dt(e,o.status,t):new B(e,o.status,t)}function Ft(o){return o.endsWith("/")?o:`${o}/`}function Nt(o,t){if(!t)return o;const e=new AbortController,n=()=>e.abort();return o.aborted||t.aborted?e.abort():(o.addEventListener("abort",n,{once:!0}),t.addEventListener("abort",n,{once:!0})),e.signal}function qt(o){return o instanceof DOMException&&o.name==="AbortError"}const jt="/api/Chat/AskMistral",Ht="/api/Chat/AskMistralStream",Ut="/api/Chat/AskChatGPT",Wt="/api/Chat/AskChatGPTStream",Vt="/api/Chat/AskClaude",Kt="/api/Chat/AskClaudeStream";class Qt{constructor(t){A(this,"http");this.http=t}ask(t,e){switch(st(e==null?void 0:e.model)){case"chatgpt":return this.askChatGPT(t,e);case"claude":return this.askClaude(t,e);default:return this.askMistral(t,e)}}async askMistral(t,e){return E(t),this.http.postText(jt,at(t,e),e)}async askChatGPT(t,e){return E(t),this.http.postText(Ut,t,e)}async askClaude(t,e){return E(t),this.http.postText(Vt,t,e)}stream(t,e){switch(st(e==null?void 0:e.model)){case"chatgpt":return this.streamChatGPT(t,e);case"claude":return this.streamClaude(t,e);default:return this.streamMistral(t,e)}}async*streamMistral(t,e){E(t),yield*this.streamWithPath(Ht,at(t,e),e)}async*streamChatGPT(t,e){E(t),yield*this.streamWithPath(Wt,t,e)}async*streamClaude(t,e){E(t),yield*this.streamWithPath(Kt,t,e)}async*streamWithPath(t,e,n){const s=(await this.http.postStream(t,e,n)).getReader(),r=new TextDecoder;let a="";try{for(;;){const{value:d,done:c}=await s.read();if(c)break;a=lt(a+r.decode(d,{stream:!0})),yield*rt(a,p=>{a=p},n==null?void 0:n.onDebug)}a=lt(a+r.decode()),yield*rt(a,()=>{a=""},n==null?void 0:n.onDebug)}finally{s.releaseLock()}}}function st(o){const t=(o??"mistral").trim().toLowerCase();return t==="mistral"||t==="chatgpt"||t==="claude"?t:"mistral"}function E(o){if(typeof o!="string"||o.trim().length===0)throw new M("prompt must be a non-empty string.")}function at(o,t){const e={userPrompt:o,systemPromptEnrichmentIDs:Array.isArray(t==null?void 0:t.systemPromptEnrichmentIDs)?t.systemPromptEnrichmentIDs:[]};return Array.isArray(t==null?void 0:t.conversationContext)&&t.conversationContext.length>0&&(e.conversationContext=t.conversationContext),e}function*rt(o,t,e){var i;let n=0;for(;;){const s=o.indexOf(`

`,n);if(s===-1){t(o.slice(n));return}const r=o.slice(n,s);n=s+2;const a=(i=r.split(`
`).find(h=>h.startsWith("event:")))==null?void 0:i.slice(6).trim(),d=r.split(`
`).filter(h=>h.startsWith("data:")).map(h=>h.startsWith("data: ")?h.slice(6):h.slice(5));if(d.length===0)continue;const c=d.join(`
`);if(a==="debug"){const h=Jt(c);h&&(e==null||e(h));continue}if(c==="[DONE]"){t("");return}const p=Gt(c);p.length>0&&(yield p)}}function Jt(o){try{const t=JSON.parse(o.trim());return t&&typeof t=="object"?t:null}catch{return null}}function lt(o){return o.replace(/\r\n/g,`
`).replace(/\r/g,`
`)}function Gt(o){const t=o.trim();if(!t)return o;try{const e=JSON.parse(t);return Yt(e)}catch{return o}}function Yt(o){if(typeof o=="string")return o;if(typeof o=="number"||typeof o=="boolean")return String(o);if(!o||typeof o!="object")return"";const t=o;for(const n of["content","token","delta","text","message","answer","response"])if(typeof t[n]=="string")return t[n];const e=t.choices;if(Array.isArray(e)&&e.length>0){const n=e[0];if(typeof n.text=="string")return n.text;if(n.delta&&typeof n.delta=="object"){const i=n.delta;if(typeof i.content=="string")return i.content}if(n.message&&typeof n.message=="object"){const i=n.message;if(typeof i.content=="string")return i.content}}return""}class dt{constructor(t={}){A(this,"chat");const e=new _t(t);this.chat=new Qt(e)}}const Zt=`
  :host {
    all: initial;
    --ialpha-primary: #ee8a6a;
    --ialpha-secondary: #0cb9c5;
    --ialpha-ink: #1f2933;
    --ialpha-panel: #ffffff;
    --ialpha-muted: #657282;
    --ialpha-border: rgba(31, 41, 51, .12);
    --ialpha-soft: #f5f7fa;
    color: var(--ialpha-ink);
    font-family: "DM Sans", Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 14px;
  }

  *, *::before, *::after { box-sizing: border-box; }
  button, textarea, input, select { font: inherit; }

  .root {
    position: fixed;
    right: 24px;
    bottom: 24px;
    width: max-content;
    height: max-content;
    z-index: 2147483000;
    color: var(--ialpha-ink);
  }

  .root--open {
    bottom: 100px;
    overscroll-behavior: contain;
  }

  .root--embedded {
    position: relative;
    right: auto;
    bottom: auto;
    z-index: auto;
    width: 100%;
    height: 100%;
    min-height: 520px;
  }

  .root--inline {
    position: relative;
    right: auto;
    bottom: auto;
    z-index: 10;
    display: inline-flex;
    vertical-align: middle;
  }

  .root--inline.root--open {
    position: fixed;
    right: 24px;
    bottom: 24px;
    z-index: 2147483000;
  }

  .root--external {
    position: fixed;
    right: 24px;
    top: 72px;
    bottom: auto;
    z-index: 2147483000;
  }

  .root--external .window:not(.window--fullscreen),
  .root--external .window--compact {
    width: min(420px, calc(100vw - 48px));
    height: min(680px, calc(100vh - 96px));
    max-width: calc(100vw - 48px);
    max-height: calc(100vh - 96px);
    min-width: 0;
  }

  .root--fullscreen {
    position: fixed;
    inset: 0;
    right: auto;
    bottom: auto;
    width: 100vw;
    height: 100vh;
    z-index: 2147483000;
  }

  .root--fullscreen .window--fullscreen {
    position: relative;
    inset: auto;
    width: 100%;
    height: 100%;
    max-width: none;
    max-height: none;
  }

  .launcher {
    min-width: 54px;
    height: 54px;
    border: 1px solid rgba(31, 41, 51, .10);
    border-radius: 999px;
    background: rgba(255, 255, 255, .92);
    color: var(--ialpha-primary);
    box-shadow: 0 12px 34px rgba(31, 41, 51, .18);
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 9px;
    padding: 0 16px;
    transition: transform .18s ease, box-shadow .18s ease, border-color .18s ease, background .18s ease;
  }

  .launcher:hover {
    transform: translateY(-1px);
    border-color: rgba(238, 138, 106, .32);
    box-shadow: 0 16px 42px rgba(31, 41, 51, .22);
  }

  .launcher svg {
    width: 22px;
    height: 22px;
  }

  .launcher--bubble {
    width: 58px;
    padding: 0;
  }

  .launcher--bubble .launcherLabel {
    display: none;
  }

  .launcher--button {
    height: 38px;
    border-radius: 10px;
    padding: 0 12px;
    background: #fff;
    color: var(--ialpha-ink);
    box-shadow: none;
    font-weight: 600;
    font-size: 13px;
  }

  .launcher--button:hover {
    background: rgba(238, 138, 106, .08);
    box-shadow: none;
  }

  .launcher--button svg {
    width: 18px;
    height: 18px;
    color: var(--ialpha-primary);
  }

  .launcherLabel {
    line-height: 1;
    white-space: nowrap;
  }

  .window {
    width: 420px;
    max-width: calc(100vw - 48px);
    height: 600px;
    max-height: calc(100vh - 150px);
    min-width: 340px;
    min-height: 400px;
    border-radius: 16px;
    background: var(--ialpha-panel);
    border: 0;
    box-shadow: 0 8px 32px rgba(0, 0, 0, .12), 0 2px 8px rgba(0, 0, 0, .08);
    overflow: hidden;
    overscroll-behavior: contain;
    display: flex;
    transition: all .3s cubic-bezier(.4, 0, .2, 1);
  }

  .window--compact {
    width: 420px;
    max-width: calc(100vw - 48px);
    height: 600px;
    max-height: calc(100vh - 150px);
  }

  .window--fullscreen {
    position: fixed;
    inset: 0;
    width: 100vw;
    height: 100vh;
    max-width: 100vw;
    max-height: 100vh;
    border-radius: 0;
  }

  .window--sidebarCollapsed .sidebar {
    display: none;
  }

  .root--embedded .window,
  .root--embedded .window--compact,
  .root--embedded .window--fullscreen {
    position: relative;
    inset: auto;
    width: 100%;
    height: 100%;
    min-height: 520px;
    max-width: none;
    max-height: none;
    min-width: 0;
    border: 1px solid var(--ialpha-border);
    border-radius: 12px;
    box-shadow: none;
  }

  .root--embedded .window--fullscreen {
    border-radius: 12px;
  }

  .sidebar {
    width: 280px;
    min-width: 280px;
    border-right: 1px solid #e5e5e5;
    background: #fafafa;
    display: flex;
    flex-direction: column;
  }

  .window--compact .sidebar {
    display: none;
  }

  .sidebarHeader {
    min-height: 65px;
    padding: 12px;
    display: flex;
    gap: 8px;
    align-items: center;
  }

  .sidebarHeader--fullscreen {
    min-height: auto;
    padding: 18px 14px 14px;
    border-bottom: 1px solid rgba(31, 41, 51, .08);
    background: rgba(255, 255, 255, .78);
    display: grid;
    gap: 18px;
    align-items: stretch;
  }

  .sidebarToolbar {
    display: flex;
    align-items: center;
    justify-content: flex-end;
    gap: 12px;
  }

  .sidebarToolbarActions {
    display: inline-flex;
    align-items: center;
    gap: 14px;
    margin-left: auto;
  }

  .sidebarToolbarButton {
    width: 34px;
    height: 34px;
    border: 0;
    border-radius: 9px;
    background: transparent;
    color: #54575b;
    cursor: pointer;
    display: grid;
    place-items: center;
  }

  .sidebarToolbarButton:hover,
  .sidebarToolbarButton--active {
    background: rgba(31, 41, 51, .06);
    color: #2f3337;
  }

  .sidebarToolbarButton:disabled {
    opacity: .38;
    cursor: not-allowed;
  }

  .sidebarToolbarButton svg {
    width: 20px;
    height: 20px;
  }

  .newConversation {
    flex: 1;
    min-width: 0;
    height: 36px;
    border: 0;
    border-radius: 8px;
    padding: 0 12px;
    background: var(--ialpha-primary);
    color: #fff;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    white-space: nowrap;
  }

  .newConversation:disabled {
    opacity: .55;
    cursor: not-allowed;
  }

  .conversationList {
    flex: 1;
    overflow-y: auto;
    overflow-x: visible;
    overscroll-behavior: contain;
    padding: 8px 10px 12px;
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .conversationRow {
    position: relative;
    min-width: 0;
    overflow: visible;
    border: 0;
    border-radius: 8px;
    background: transparent;
    width: 100%;
    display: grid;
    grid-template-columns: 1fr auto;
    gap: 4px;
    align-items: center;
  }

  .conversationRow:hover {
    background: rgba(31, 41, 51, .04);
  }

  .conversationRow--active {
    background: rgba(31, 41, 51, .08);
  }

  .conversationRow--archived {
    background: transparent;
  }

  .conversationMain {
    min-width: 0;
    min-height: 32px;
    border: 0;
    border-radius: 8px;
    background: transparent;
    padding: 0 8px;
    color: inherit;
    cursor: pointer;
    text-align: left;
  }

  .conversationMain > span {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    align-items: center;
    gap: 8px;
    min-width: 0;
    max-width: 100%;
  }

  .conversationTitle {
    display: block;
    min-width: 0;
    max-width: 100%;
    font-size: 13px;
    font-weight: 400;
    line-height: 32px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .conversationMeta {
    display: block;
    min-width: 0;
    max-width: 100%;
    color: #8b929a;
    font-size: 12px;
    line-height: 32px;
    margin-top: 0;
    white-space: nowrap;
  }

  .conversationActions {
    display: flex;
    min-width: 0;
    flex: 0 0 auto;
    gap: 2px;
    align-items: center;
    padding-right: 2px;
  }

  .conversationMenu {
    position: fixed;
    width: 170px;
    background: #fff;
    border: 1px solid rgba(0, 0, 0, .08);
    border-radius: 10px;
    box-shadow: 0 10px 32px rgba(0, 0, 0, .16);
    overflow: hidden;
    z-index: 2147483002;
  }

  .conversationMenuButton {
    width: 100%;
    height: 40px;
    border: 0;
    background: #fff;
    color: #333;
    cursor: pointer;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 10px;
    text-align: left;
  }

  .conversationMenuButton:hover {
    background: rgba(0, 0, 0, .04);
  }

  .conversationMenuButton--danger {
    color: #fc4b6c;
  }

  .shell {
    flex: 1;
    min-width: 0;
    min-height: 0;
    display: flex;
    flex-direction: column;
    background: var(--ialpha-panel);
  }

  .header {
    position: relative;
    min-height: 57px;
    padding: 12px 16px;
    border-bottom: 1px solid rgba(0, 0, 0, .08);
    background: #fff;
    color: var(--ialpha-ink);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    cursor: grab;
    user-select: none;
  }

  .header:active {
    cursor: grabbing;
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
  }

  .sidebarRestoreButton {
    flex: 0 0 auto;
  }
  
  .sidebarRestoreButton svg {
    width: 20px !important;
    height: 20px !important;
  }
  
  .conversationSelector {
    min-width: 0;
    max-width: 220px;
    height: 36px;
    border: 1px solid rgba(31, 41, 51, .12);
    border-radius: 20px;
    padding: 0 12px;
    background: rgba(255, 255, 255, .92);
    color: #333;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }

  .conversationDropdown {
    position: absolute;
    top: 52px;
    left: 16px;
    width: 300px;
    max-width: calc(100vw - 64px);
    max-height: min(520px, calc(100vh - 96px));
    background: #fff;
    border: 1px solid rgba(0, 0, 0, .08);
    border-radius: 12px;
    box-shadow: 0 12px 42px rgba(0, 0, 0, .18);
    overflow: visible;
    z-index: 4;
    display: flex;
    flex-direction: column;
  }

  .conversationDropdownHeader {
    min-height: 44px;
    padding: 8px 12px;
    border-bottom: 1px solid #e5e5e5;
    display: flex;
    align-items: center;
    justify-content: flex-end;
    gap: 10px;
  }

  .conversationDropdownActions {
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .conversationSectionTitle {
    padding: 8px 16px 2px;
    font-size: 12px;
    font-weight: 700;
    color: #4b5563;
  }

  .conversationDropdownList {
    flex: 1 1 auto;
    min-height: 80px;
    max-height: none;
    overflow-y: auto;
    overflow-x: visible;
    overscroll-behavior: contain;
    padding: 8px;
  }

  .conversationSearch {
    padding: 8px;
    border-bottom: 1px solid rgba(0, 0, 0, .06);
    background: #fff;
  }

  .conversationSearch--fullscreen {
    padding: 0;
    border-bottom: 0;
    background: transparent;
  }

  .conversationSearchFrame {
    height: 44px;
    border: 1px solid rgba(31, 41, 51, .08);
    border-radius: 12px;
    background: rgba(245, 245, 245, .9);
    color: #85888c;
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 0 13px;
  }

  .conversationSearchFrame:focus-within {
    border-color: rgba(12, 185, 197, .34);
    box-shadow: 0 0 0 3px rgba(12, 185, 197, .08);
    background: #fff;
  }

  .conversationSearchFrame svg {
    width: 20px;
    height: 20px;
    flex: 0 0 auto;
  }

  .conversationSearchInput {
    width: 100%;
    height: 34px;
    border: 1px solid rgba(31, 41, 51, .14);
    border-radius: 8px;
    padding: 0 10px;
    color: var(--ialpha-ink);
    outline: none;
  }

  .conversationSearchFrame .conversationSearchInput {
    height: 100%;
    border: 0;
    border-radius: 0;
    padding: 0;
    background: transparent;
    font-size: 15px;
  }

  .conversationSearchFrame .conversationSearchInput:focus {
    border-color: transparent;
    box-shadow: none;
  }

  .conversationSearchInput:focus {
    border-color: var(--ialpha-primary);
    box-shadow: 0 0 0 3px rgba(238, 138, 106, .12);
  }

  .conversationSelector:hover {
    background: rgba(31, 41, 51, .04);
    border-color: rgba(31, 41, 51, .18);
  }

  .conversationSelectorTitle {
    flex: 1 1 auto;
    min-width: 0;
    max-width: 145px;
    font-size: 13px;
    font-weight: 500;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .brandIcon {
    width: 28px;
    height: 28px;
    border-radius: 999px;
    background: rgba(238, 138, 106, .12);
    color: var(--ialpha-primary);
    display: grid;
    place-items: center;
    flex: 0 0 auto;
  }

  .headerTitle {
    font-size: 15px;
    font-weight: 600;
    line-height: 1.2;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .headerSubtitle {
    display: none;
    font-size: 11px;
    line-height: 1.2;
    opacity: .75;
    margin-top: 2px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .headerActions {
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .iconButton {
    position: relative;
    width: 34px;
    height: 34px;
    border: 0;
    border-radius: 8px;
    background: transparent;
    color: inherit;
    cursor: pointer;
    display: grid;
    place-items: center;
  }

  .iconButton:hover {
    background: rgba(0, 0, 0, .04);
  }

  .iconButton--dark {
    color: var(--ialpha-muted);
  }

  .iconButton--dark:hover {
    background: rgba(31, 41, 51, .08);
    color: var(--ialpha-ink);
  }

  .iconButton--active {
    background: rgba(238, 138, 106, .12);
    color: var(--ialpha-primary);
  }

  .tooltipOverlay {
    position: absolute;
    z-index: 2147483003;
    width: max-content;
    max-width: min(520px, calc(100vw - 32px));
    padding: 5px 8px;
    border-radius: 6px;
    background: rgba(31, 41, 51, .95);
    color: #fff;
    font-size: 12px;
    line-height: 1.2;
    white-space: normal;
    overflow-wrap: anywhere;
    word-break: normal;
    pointer-events: none;
    box-shadow: 0 6px 18px rgba(0, 0, 0, .16);
  }

  .tooltipOverlay::after {
    content: "";
    position: absolute;
    left: var(--tooltip-arrow-left, 50%);
    transform: translateX(-50%);
    border: 5px solid transparent;
  }

  .tooltipOverlay--top::after {
    top: 100%;
    border-top-color: rgba(31, 41, 51, .95);
  }

  .tooltipOverlay--bottom::after {
    bottom: 100%;
    border-bottom-color: rgba(31, 41, 51, .95);
  }

  .messages {
    min-height: 0;
    flex: 1;
    overflow-y: auto;
    overscroll-behavior: contain;
    padding: 20px;
    background: #fff;
  }

  .welcome {
    min-height: 100%;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    padding: 32px 24px;
    text-align: center;
  }

  .welcomeInner {
    width: min(520px, 100%);
  }

  .welcomeIcon {
    width: 80px;
    height: 80px;
    margin: 0 auto 20px;
    border-radius: 999px;
    background: linear-gradient(135deg, rgba(238, 138, 106, .1), rgba(12, 185, 197, .1));
    color: var(--ialpha-primary);
    display: grid;
    place-items: center;
  }

  .welcomeIcon svg {
    width: 64px;
    height: 64px;
  }

  .welcomeTitle {
    margin: 0;
    font-size: 18px;
    line-height: 1.2;
    font-weight: 600;
  }

  .welcomeText {
    margin: 6px auto 0;
    max-width: 360px;
    color: var(--ialpha-muted);
    line-height: 1.45;
  }

  .suggestions {
    width: 100%;
    max-width: 320px;
    margin: 24px auto 0;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .suggestion {
    width: 100%;
    min-height: 42px;
    border: 1px solid var(--ialpha-border);
    border: 1px solid rgba(0, 0, 0, .15);
    border-radius: 12px;
    background: transparent;
    color: var(--ialpha-ink);
    padding: 12px 16px;
    cursor: pointer;
    text-align: left;
    display: flex;
    gap: 9px;
    align-items: center;
  }

  .suggestion:hover {
    background: rgba(238, 138, 106, .08);
    border-color: rgba(238, 138, 106, .3);
    box-shadow: none;
  }

  .suggestion svg {
    width: 16px;
    height: 16px;
    flex: 0 0 auto;
  }

  .composerInsights {
    display: grid;
    gap: 8px;
    margin-bottom: 10px;
    overflow: hidden;
    padding: 10px;
    border: 1px solid rgba(31, 41, 51, .08);
    border-radius: 14px;
    background: rgba(255, 255, 255, .96);
    box-shadow: 0 12px 30px rgba(31, 41, 51, .08);
  }

  .insightBlock {
    display: grid;
    gap: 7px;
  }

  .insightHeader {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    color: #6f7882;
    font-size: 12px;
    font-weight: 700;
  }

  .insightHeader button {
    border: 0;
    background: transparent;
    color: var(--ialpha-primary);
    cursor: pointer;
    font-size: 12px;
    font-weight: 700;
    padding: 0;
  }

  .promptChipRow {
    display: flex;
    align-items: center;
    gap: 7px;
    flex-wrap: wrap;
  }

  .promptChip {
    min-width: 0;
    min-height: 30px;
    max-width: min(360px, 100%);
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 999px;
    background: rgba(245, 247, 250, .92);
    color: #45515c;
    cursor: pointer;
    padding: 6px 10px;
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-size: 12px;
    line-height: 1.2;
  }

  .promptChip:hover,
  .promptChip--active {
    border-color: rgba(238, 138, 106, .34);
    background: rgba(238, 138, 106, .08);
    color: #33404c;
  }

  .promptChip span {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .sidebarInsights {
    padding: 8px 12px 4px;
    border-bottom: 1px solid rgba(31, 41, 51, .06);
    background: #fff;
  }

  .sidebarRecent {
    border-bottom: 1px solid rgba(31, 41, 51, .06);
    background: #fff;
  }

  .sidebarRecentToggle {
    width: calc(100% - 24px);
    min-height: 34px;
    margin: 6px 12px;
    border: 0;
    border-radius: 10px;
    background: transparent;
    color: #657282;
    cursor: pointer;
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 12px;
    font-weight: 700;
    text-align: left;
  }

  .sidebarRecentToggle:hover,
  .sidebarRecentToggle--active {
    background: rgba(31, 41, 51, .05);
    color: #33404c;
  }

  .sidebarRecentToggle svg {
    width: 15px;
    height: 15px;
    flex: 0 0 auto;
  }

  .sidebarRecentToggle svg:last-child {
    margin-left: auto;
  }

  .sidebarRecentToggle span {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .sidebarRecentPanel {
    padding: 0 10px 10px;
  }

  .questionSectionTitle {
    margin: 6px 12px;
    padding: 1px 6px;
    font-size: 12px;
    font-weight: 700;
    color: #4b5563;
  }

  .questionList {
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .questionRow {
    width: 100%;
    min-height: 32px;
    border: 0;
    border-radius: 8px;
    background: transparent;
    color: #3f4852;
    cursor: pointer;
    padding: 0 8px;
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    align-items: center;
    gap: 8px;
    text-align: left;
  }

  .questionRow:hover,
  .questionRow:focus {
    background: rgba(31, 41, 51, .06);
    outline: none;
  }

  .questionTitle {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    font-size: 13px;
    font-weight: 400;
  }

  .questionMeta {
    color: #8b929a;
    font-size: 12px;
    line-height: 1;
    white-space: nowrap;
  }

  .sidebarInsights .promptChipRow {
    display: grid;
    gap: 6px;
  }

  .sidebarInsights .promptChip {
    width: 100%;
    max-width: 100%;
    justify-content: flex-start;
  }

  .messageList {
    display: flex;
    flex-direction: column;
    gap: 16px;
  }

  .messageRow {
    display: flex;
  }

  .messageRow--user {
    justify-content: flex-end;
  }

  .messageUser {
    display: flex;
    flex-direction: column;
    align-items: flex-end;
    max-width: 80%;
  }

  .messageRow--editing .messageUser {
    width: min(720px, 100%);
    max-width: 100%;
  }

  .messageAssistant {
    width: 100%;
  }

  .messageAssistantHeader {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 8px;
  }

  .messageAvatar {
    width: 28px;
    height: 28px;
    border-radius: 999px;
    background: var(--ialpha-secondary);
    color: #fff;
    display: grid;
    place-items: center;
    flex: 0 0 auto;
  }

  .messageAvatar img,
  .brandIcon img,
  .welcomeIcon img {
    width: 100%;
    height: 100%;
    border-radius: inherit;
    object-fit: cover;
    display: block;
  }

  .messageLabel {
    font-size: 13px;
    font-weight: 600;
    color: #333;
  }

  .messageTime {
    font-size: 11px;
    color: #999;
    opacity: 0;
    transition: opacity .15s ease;
  }

  .messageRow:hover .messageTime,
  .messageRow:focus-within .messageTime {
    opacity: 1;
  }

  .messageAssistantHeader .messageTime {
    margin-left: auto;
  }

  .messageAssistantBody {
    padding-left: 36px;
  }

  .messageThinking {
    width: min(720px, 100%);
    margin: 0 0 18px;
    color: var(--ialpha-muted);
    font-size: 14px;
    line-height: 1.45;
    display: flex;
    flex-direction: column;
  }

  .messageThinkingLabel {
    color: #6f7378;
    font-weight: 400;
    font-variant-numeric: tabular-nums;
  }

  .messageThinkingDivider {
    width: 100%;
    height: 1px;
    margin: 10px 0 18px;
    background: rgba(31, 41, 51, .12);
  }

  .messageThinkingBody {
    flex: 1 1 auto;
  }

  .messageThinkingState {
    color: #a0a3a7;
    font-weight: 400;
    animation: ialphaThinkingText 2.2s infinite ease-in-out;
  }

  .messageWorkSummary {
    width: min(720px, 100%);
    margin: 0 0 18px;
    color: #72767b;
    font-size: 14px;
    line-height: 1.45;
    font-variant-numeric: tabular-nums;
  }

  .messageWorkSummaryLabel {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-weight: 400;
  }

  .messageWorkSummaryChevron {
    color: #a0a3a7;
    font-size: 24px;
    line-height: 1;
  }

  .messageWorkSummaryDivider {
    width: 100%;
    height: 1px;
    margin: 10px 0 0;
    background: rgba(31, 41, 51, .08);
  }

  .messageActions {
    opacity: 0;
    margin-top: 8px;
    display: flex;
    flex-wrap: wrap;
    gap: 2px;
    transition: opacity .15s ease;
  }

  .messageAssistant:hover .messageActions,
  .messageRow--streaming .messageActions {
    opacity: 1;
  }

  .messageUser:hover .messageActions {
    opacity: 1;
  }

  .messageExport {
    position: relative;
    display: inline-flex;
  }

  .messageExportMenu {
    position: absolute;
    left: 0;
    bottom: calc(100% + 6px);
    z-index: 60;
    min-width: 128px;
    padding: 5px;
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 10px;
    background: #fff;
    box-shadow: 0 16px 36px rgba(31, 41, 51, .16);
    display: grid;
    gap: 2px;
  }

  .messageExportMenuButton {
    width: 100%;
    border: 0;
    border-radius: 7px;
    background: transparent;
    color: #30353a;
    cursor: pointer;
    font: inherit;
    font-size: 13px;
    font-weight: 650;
    padding: 8px 9px;
    text-align: left;
  }

  .messageExportMenuButton:hover {
    background: #f2f4f6;
  }

  .feedbackPanel {
    width: min(520px, 100%);
    margin-top: 8px;
    padding: 9px;
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 12px;
    background: #fbfcfd;
    display: grid;
    gap: 7px;
  }

  .feedbackPanelTitle {
    color: #5d6874;
    font-size: 12px;
    font-weight: 700;
  }

  .feedbackReasonList {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .outOfScopePanel {
    width: min(640px, 100%);
    margin-top: 10px;
    padding: 11px;
    border: 1px solid rgba(12, 185, 197, .18);
    border-radius: 12px;
    background: rgba(12, 185, 197, .06);
    display: grid;
    gap: 8px;
  }

  .outOfScopeTitle {
    color: #42606a;
    font-size: 12px;
    font-weight: 800;
  }

  .messageBubble {
    max-width: 100%;
    border-radius: 20px;
    padding: 12px 16px;
    font-size: 14px;
    line-height: 1.6;
    overflow-wrap: anywhere;
  }

  .messageBubble--user {
    background: #f0f0f0;
    color: #1a1a1a;
    border-radius: 20px 20px 4px 20px;
    box-shadow: 0 1px 2px rgba(0, 0, 0, .05);
  }

  .messageBubble--assistant {
    background: transparent;
    color: #1a1a1a;
    border: 0;
    border-radius: 0;
    box-shadow: none;
    padding: 0;
  }

  .messageEdit {
    width: 100%;
    display: grid;
    gap: 8px;
  }

  .messageEditTextarea {
    width: 100%;
    box-sizing: border-box;
    min-height: 84px;
    border: 1px solid rgba(31, 41, 51, .18);
    border-radius: 12px;
    padding: 10px 12px;
    color: var(--ialpha-ink);
    outline: none;
    resize: vertical;
  }

  .messageEditActions {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
  }

  .messageEdited {
    margin-top: 2px;
    color: #999;
    font-size: 11px;
  }

  .messageContent {
    white-space: pre-wrap;
  }

  .messageBubble--user .messageContent {
    white-space: pre-wrap;
  }

  .messageContent p {
    margin: 0 0 10px;
  }

  .messageContent p:last-child {
    margin-bottom: 0;
  }

  .messageContent h1,
  .messageContent h2,
  .messageContent h3 {
    margin: 14px 0 8px;
    color: #1f2933;
    line-height: 1.25;
    font-weight: 700;
  }

  .messageContent h1:first-child,
  .messageContent h2:first-child,
  .messageContent h3:first-child {
    margin-top: 0;
  }

  .messageContent h1 {
    font-size: 18px;
  }

  .messageContent h2 {
    font-size: 16px;
  }

  .messageContent h3 {
    font-size: 14px;
  }

  .messageContent blockquote {
    margin: 10px 0;
    padding: 8px 12px;
    border-left: 3px solid rgba(12, 185, 197, .45);
    border-radius: 0 8px 8px 0;
    background: rgba(12, 185, 197, .06);
    color: #445160;
  }

  .messageContent hr {
    height: 1px;
    border: 0;
    margin: 14px 0;
    background: rgba(31, 41, 51, .12);
  }

  .messageTableWrap {
    margin: 10px 0;
    max-width: 100%;
    overflow-x: auto;
  }

  .messageContent table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }

  .messageContent th,
  .messageContent td {
    border: 1px solid rgba(31, 41, 51, .12);
    padding: 7px 9px;
    text-align: left;
    vertical-align: top;
  }

  .messageContent th {
    background: #f5f7fa;
    font-weight: 700;
  }

  .messageReferences {
    margin-top: 10px;
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .messageReference {
    min-width: 0;
    max-width: 240px;
    min-height: 28px;
    border: 1px solid rgba(31, 41, 51, .12);
    border-radius: 8px;
    padding: 5px 8px;
    background: #fff;
    color: #445160;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;
    line-height: 1.2;
    text-decoration: none;
  }

  .messageReference:hover {
    border-color: rgba(12, 185, 197, .35);
    color: var(--ialpha-secondary);
  }

  .messageReference svg {
    width: 14px;
    height: 14px;
    flex: 0 0 auto;
  }

  .messageReferenceLabel {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .messageContent strong,
  .messageContent b {
    font-weight: inherit;
  }

  .messageContent em,
  .messageContent i {
    font-style: inherit;
  }

  .messageContent ul,
  .messageContent ol {
    margin: 8px 0 8px 18px;
    padding: 0;
  }

  .messageContent li + li {
    margin-top: 4px;
  }

  .messageContent code {
    border-radius: 5px;
    background: rgba(31, 41, 51, .08);
    padding: 2px 5px;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
    font-size: .92em;
  }

  .messageContent pre {
    margin: 10px 0;
    padding: 12px;
    border-radius: 10px;
    background: #f5f7fa;
    overflow: auto;
  }

  .messageContent pre code {
    padding: 0;
    background: transparent;
  }

  .messageContent a {
    color: var(--ialpha-secondary);
    text-decoration: underline;
    text-underline-offset: 2px;
  }

  .messageContent .entityLink {
    font-weight: 600;
    text-decoration-thickness: 1px;
  }

  .messageContent .entityCardList {
    display: grid;
    gap: 8px;
    margin: 2px 0;
    white-space: normal;
  }

  .messageContent .entityCardTextLine {
    white-space: pre-wrap;
  }

  .messageContent .entityCard {
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 10px;
    background: #fff;
    padding: 10px 12px;
    box-shadow: 0 1px 4px rgba(31, 41, 51, .07);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .messageContent .entityCardMain {
    display: flex;
    align-items: baseline;
    gap: 8px;
    min-width: 0;
    font-size: 13px;
    line-height: 1.35;
  }

  .messageContent .entityCardLink {
    flex: 0 0 auto;
    color: var(--ialpha-secondary);
    font-weight: 700;
    text-decoration: none;
  }

  .messageContent .entityCardLink:hover {
    text-decoration: underline;
    text-underline-offset: 2px;
  }

  .messageContent .entityCardTitle {
    min-width: 0;
    color: var(--ialpha-ink);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .messageContent .entityCardMeta {
    margin-top: 5px;
    color: #4f5965;
    font-size: 12px;
    line-height: 1.35;
  }

  .messageContent .entityCardMetaLink {
    color: var(--ialpha-secondary);
    font-weight: 600;
    text-decoration: none;
  }

  .messageContent .entityCardMetaLink:hover {
    text-decoration: underline;
    text-underline-offset: 2px;
  }

  .messageContent .entityCardSubCard {
    border: 1px solid rgba(31, 41, 51, .08);
    border-radius: 6px;
    padding: 6px 10px;
    background: #f4f6f9;
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    margin-top: 4px;
    font-size: 12px;
  }

  .messageContent .entityCardAddress,
  .messageContent .entityCardName {
    color: #5d6874;
    font-size: 12px;
  }

  .typing {
    display: inline-flex;
    gap: 4px;
    align-items: center;
  }

  .typing span {
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: var(--ialpha-muted);
    animation: ialphaPulse 1s infinite ease-in-out;
  }

  .typing span:nth-child(2) { animation-delay: .12s; }
  .typing span:nth-child(3) { animation-delay: .24s; }

  @keyframes ialphaPulse {
    0%, 80%, 100% { opacity: .3; transform: translateY(0); }
    40% { opacity: 1; transform: translateY(-3px); }
  }

  @keyframes ialphaSpin {
    to { transform: rotate(360deg); }
  }

  @keyframes ialphaThinkingText {
    0%, 100% { opacity: .38; }
    50% { opacity: .9; }
  }

  .status {
    align-self: flex-start;
    margin: 0 20px 4px;
    min-height: 26px;
    padding: 5px 10px;
    border: 1px solid rgba(31, 41, 51, .08);
    border-radius: 999px;
    color: #445160;
    font-size: 12px;
    line-height: 1.2;
    background: rgba(245, 247, 250, .92);
    display: inline-flex;
    align-items: center;
    gap: 7px;
    width: fit-content;
    max-width: calc(100% - 40px);
    box-shadow: 0 6px 20px rgba(31, 41, 51, .05);
  }

  .status::before {
    content: "";
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: var(--ialpha-secondary);
    flex: 0 0 auto;
  }

  .composer {
    border-top: 0;
    padding: 14px 20px 16px;
    background: #fff;
  }

  .agentPicker {
    position: relative;
    flex: 0 0 auto;
  }

  .agentPickerButton {
    min-width: 96px;
    height: 36px;
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 12px;
    padding: 0 10px 0 12px;
    color: #36414c;
    font-size: 12px;
    font-weight: 600;
    line-height: 1;
    background: #f5f7f8;
    outline: none;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    transition: border-color .16s ease, background .16s ease;
  }

  .agentPickerButton:hover,
  .agentPickerButton:focus,
  .agentPickerButton[aria-expanded="true"] {
    border-color: rgba(238, 138, 106, .34);
    background: #fff;
  }

  .agentPickerButton svg {
    width: 13px;
    height: 13px;
    color: #7a8490;
  }

  .agentPickerButton span,
  .agentPickerOption span {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .agentPickerButton:disabled {
    opacity: .55;
    cursor: not-allowed;
  }

  .agentPickerMenu {
    position: absolute;
    left: 0;
    bottom: calc(100% + 8px);
    width: 144px;
    padding: 5px;
    border: 1px solid rgba(31, 41, 51, .1);
    border-radius: 12px;
    background: #fff;
    box-shadow: 0 14px 34px rgba(31, 41, 51, .16);
    z-index: 8;
  }

  .agentPickerOption {
    width: 100%;
    height: 34px;
    border: 0;
    border-radius: 8px;
    padding: 0 10px;
    background: transparent;
    color: #3d4650;
    cursor: pointer;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 12px;
    font-weight: 600;
    text-align: left;
  }

  .agentPickerOption:hover,
  .agentPickerOption--active {
    background: rgba(238, 138, 106, .1);
    color: var(--ialpha-primary);
  }

  .inputDivider {
    width: 1px;
    height: 24px;
    background: rgba(31, 41, 51, .1);
    flex: 0 0 auto;
  }

  .errorDetails {
    margin-top: 8px;
    border: 1px solid rgba(252, 75, 108, .18);
    border-radius: 8px;
    padding: 8px 10px;
    color: #7a2436;
    background: rgba(252, 75, 108, .06);
    font-size: 12px;
  }

  .errorDetails summary {
    cursor: pointer;
    font-weight: 600;
  }

  .errorDetails pre {
    margin: 8px 0 0;
    max-height: 180px;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    overflow: auto;
    overscroll-behavior: contain;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
  }

  .debugGrid {
    margin-top: 8px;
    display: grid;
    gap: 8px;
  }

  .debugItem {
    display: grid;
    gap: 3px;
  }

  .debugItemLabel {
    color: #657282;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
  }

  .debugItemValue {
    color: #24303d;
    font-size: 12px;
    overflow-wrap: anywhere;
  }

  .debugCode {
    margin: 0;
    max-height: 220px;
    border-radius: 6px;
    background: rgba(31, 41, 51, .04);
    padding: 8px;
    color: #24303d;
    white-space: pre-wrap;
    overflow: auto;
    overscroll-behavior: contain;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
  }

  .messageBubble--error {
    display: inline-flex;
    max-width: min(680px, 100%);
    border: 1px solid rgba(252, 75, 108, .18);
    border-radius: 12px;
    padding: 12px 14px;
    background: rgba(252, 75, 108, .06);
    color: #7a2436;
  }

  .inputRow {
    display: flex;
    align-items: center;
    gap: 12px;
    min-height: 56px;
    border: 1px solid rgba(31, 41, 51, .13);
    border-radius: 18px;
    padding: 6px 6px 6px 10px;
    background: #fff;
    box-shadow: 0 8px 24px rgba(31, 41, 51, .06);
    transition: border-color .16s ease, box-shadow .16s ease, background .16s ease;
  }

  .inputRow:focus-within {
    border-color: rgba(238, 138, 106, .38);
    background: #fff;
    box-shadow: 0 10px 28px rgba(31, 41, 51, .08), 0 0 0 3px rgba(238, 138, 106, .08);
  }

  .composerToolButton {
    flex-shrink: 0;
    width: 38px;
    height: 38px;
    border: 0;
    border-radius: 12px;
    background: rgba(31, 41, 51, .04);
    color: #657282;
    cursor: pointer;
    display: grid;
    place-items: center;
    transition: background .15s ease, color .15s ease;
  }

  .composerToolButton:hover,
  .composerToolButton--active {
    background: rgba(12, 185, 197, .1);
    color: var(--ialpha-secondary);
  }

  .composerToolButton svg {
    width: 17px;
    height: 17px;
  }

  .textarea {
    flex: 1;
    min-width: 0;
    min-height: 38px;
    max-height: 130px;
    resize: none;
    border: none;
    padding: 9px 0;
    color: var(--ialpha-ink);
    outline: none;
    line-height: 1.35;
    background: transparent;
  }

  .textarea::placeholder {
    color: rgba(31, 41, 51, .5);
  }

  .send {
    flex-shrink: 0;
    width: 44px;
    height: 44px;
    border: 0;
    border-radius: 50%;
    background: var(--ialpha-primary);
    color: #fff;
    cursor: pointer;
    display: grid;
    place-items: center;
    box-shadow: 0 8px 18px rgba(238, 138, 106, .24);
    transition: transform .16s ease, box-shadow .16s ease, filter .16s ease;
  }

  .send:hover {
    filter: saturate(1.04);
    box-shadow: 0 10px 22px rgba(238, 138, 106, .3);
    transform: translateY(-1px);
  }

  .send:active {
    transform: translateY(0);
  }

  .send--stop {
    background: #fc4b6c;
  }

  .send--stop svg {
    width: 18px;
    height: 18px;
  }

  .send:disabled {
    opacity: .45;
    cursor: not-allowed;
  }

  .dialogOverlay {
    position: fixed;
    inset: 0;
    z-index: 2147483001;
    background: rgba(20, 32, 43, .34);
    display: grid;
    place-items: center;
    padding: 20px;
  }

  .dialog {
    width: min(360px, 100%);
    border-radius: 12px;
    background: #fff;
    box-shadow: 0 18px 60px rgba(0, 0, 0, .28);
    overflow: hidden;
  }

  .dialogHeader {
    padding: 18px 20px 8px;
    font-size: 18px;
    font-weight: 600;
    color: #1a1a1a;
  }

  .dialogBody {
    padding: 8px 20px 16px;
    color: #555;
    line-height: 1.45;
  }

  .dialogInput {
    width: 100%;
    height: 40px;
    border: 1px solid rgba(0, 0, 0, .18);
    border-radius: 8px;
    padding: 0 10px;
    color: #1a1a1a;
    outline: none;
  }

  .dialogInput:focus {
    border-color: var(--ialpha-primary);
    box-shadow: 0 0 0 3px rgba(238, 138, 106, .14);
  }

  .dialogActions {
    padding: 8px 12px 12px;
    display: flex;
    justify-content: flex-end;
    gap: 8px;
  }

  .dialogButton {
    height: 36px;
    border: 0;
    border-radius: 8px;
    padding: 0 14px;
    background: transparent;
    color: #333;
    cursor: pointer;
  }

  .dialogButton:hover {
    background: rgba(0, 0, 0, .04);
  }

  .dialogButton--primary {
    background: var(--ialpha-primary);
    color: #fff;
  }

  .dialogButton--danger {
    background: #fc4b6c;
    color: #fff;
  }

  .mobileConversationBar {
    display: none;
    gap: 8px;
    padding: 10px 12px;
    border-bottom: 1px solid var(--ialpha-border);
    background: #fbfcfd;
  }

  .conversationSelect {
    flex: 1;
    min-width: 0;
    height: 34px;
    border: 1px solid var(--ialpha-border);
    border-radius: 8px;
    padding: 0 8px;
    background: #fff;
    color: var(--ialpha-ink);
  }

  svg {
    width: 16px;
    height: 16px;
    display: block;
  }

  @media (max-width: 760px) {
    .root { right: 12px; bottom: 24px; }
    .root--open { bottom: 80px; }
    .window, .window--compact, .window--fullscreen {
      position: fixed;
      right: 12px;
      left: auto;
      top: auto;
      bottom: 80px;
      width: calc(100vw - 24px);
      height: calc(100vh - 120px);
      max-width: calc(100vw - 24px);
      max-height: calc(100vh - 120px);
      min-width: 300px;
      border-radius: 16px;
    }
    .window--fullscreen { inset: 0; width: 100vw; height: 100vh; max-width: 100vw; max-height: 100vh; border-radius: 0; }
    .sidebar { display: none; }
    .mobileConversationBar { display: flex; }
    .messageBubble { max-width: 92%; }
    .agentPickerButton { min-width: 90px; }
    .conversationDropdown { left: 12px; right: 12px; width: auto; max-width: none; }
    .root--embedded { min-height: 520px; }
    .root--inline.root--open { right: 12px; bottom: 80px; }
    .root--fullscreen {
      inset: 0;
      right: auto;
      bottom: auto;
      width: 100vw;
      height: 100vh;
    }
    .root--external {
      right: 12px;
      left: 12px;
      top: 72px;
      bottom: auto;
    }
    .root--external .window:not(.window--fullscreen),
    .root--external .window--compact {
      position: relative;
      right: auto;
      left: auto;
      top: auto;
      bottom: auto;
      width: 100%;
      height: calc(100vh - 96px);
      max-width: 100%;
      max-height: calc(100vh - 96px);
      min-width: 0;
    }
    .root--embedded .window,
    .root--embedded .window--compact,
    .root--embedded .window--fullscreen {
      position: relative;
      right: auto;
      left: auto;
      top: auto;
      bottom: auto;
      width: 100%;
      height: 100%;
      max-width: none;
      max-height: none;
    }
  }
`,Xt=`
  :host {
    all: initial;
    --ialpha-primary: #ee8a6a;
    --ialpha-secondary: #0cb9c5;
    --ialpha-ink: #1f2933;
    --ialpha-panel: #ffffff;
    --ialpha-muted: #657282;
    --ialpha-border: rgba(31, 41, 51, .12);
    color: var(--ialpha-ink);
    font-family: "DM Sans", Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 14px;
    display: block;
  }

  *, *::before, *::after { box-sizing: border-box; }
  button, textarea { font: inherit; }

  .inputRow {
    display: flex;
    align-items: center;
    gap: 8px;
    border: 1px solid rgba(31, 41, 51, .18);
    border-radius: 28px;
    padding: 4px 4px 4px 16px;
    background: #fff;
  }

  .inputRow:focus-within {
    border-color: var(--ialpha-secondary);
    box-shadow: 0 0 0 3px rgba(12, 185, 197, .14);
  }

  .textarea {
    flex: 1;
    min-width: 0;
    min-height: 38px;
    max-height: 130px;
    resize: none;
    border: none;
    padding: 8px 0;
    color: var(--ialpha-ink);
    outline: none;
    line-height: 1.35;
    background: transparent;
  }

  .send {
    flex-shrink: 0;
    width: 40px;
    height: 40px;
    border: 0;
    border-radius: 50%;
    background: var(--ialpha-primary);
    color: #fff;
    cursor: pointer;
    display: grid;
    place-items: center;
  }

  .send--stop { background: #fc4b6c; }
  .send--stop svg { width: 18px; height: 18px; }
  .send:disabled { opacity: .45; cursor: not-allowed; }
`,te="https://localhost:5001/api",ee="ialpha-chatbot",ne="Assistant iAlpha",ie="Assistant conversationnel",oe="Ecrivez votre message...",se="Assistant",ae="Comment puis-je vous aider ?",re="Posez-moi vos questions.",le=["Quelle est la duree moyenne des locations en 2025 ?","Combien d'appartements sont disponibles ?","Quel est le numéro de téléphone du contact du bien 1111 ?"],de=[{value:"mistral",label:"Mistral",stream:!0},{value:"chatgpt",label:"ChatGPT",stream:!0},{value:"claude",label:"Claude",stream:!0}],ce=["Si la donnee est indisponible, le dire clairement.","Ne pas inventer de resultat."],H=[{id:"district",systemPromptEnrichmentID:0,label:"Par arrondissement",constraint:"Si possible, preciser par arrondissement."},{id:"propertyType",systemPromptEnrichmentID:1,label:"Par type de bien",constraint:"Si possible, preciser par type de bien."},{id:"period",systemPromptEnrichmentID:2,label:"Sur une periode",constraint:"Si une periode est pertinente, la preciser clairement."},{id:"short",systemPromptEnrichmentID:3,label:"Reponse courte",constraint:"Repondre de maniere courte et directement exploitable."},{id:"detailed",systemPromptEnrichmentID:4,label:"Reponse detaillee",constraint:"Donner une reponse detaillee avec les points metier importants."},{id:"numbersOnly",systemPromptEnrichmentID:5,label:"Chiffres si possible",constraint:"Inclure les chiffres uniquement si la donnee est disponible."}],pe=["Reponse incorrecte","Trop vague","Hors sujet","Manque de donnees","Trop longue"],he=[{label:"Questions sur les logements",prompt:"Combien de logements sont disponibles actuellement ?"},{label:"Questions sur les contacts",prompt:"Quels contacts sont lies a ce logement ?"},{label:"Questions sur les locations",prompt:"Quelle est la duree moyenne des locations ?"},{label:"Questions sur la facturation",prompt:"Quel est le panier moyen facture ?"}],ue={conversationchange:"onConversationChange",conversationclear:"onConversationClear"},U="ialpha-chatbot",ge={contactid:"contactID",contact:"contactID",rentalid:"rentalID",rental:"rentalID",location:"rentalID",companyid:"companyID",company:"companyID",entreprise:"companyID",accommodationid:"accommodationID",accommodation:"accommodationID",bien:"accommodationID",logement:"accommodationID"},me=/\b(contactID|contact|rentalID|rental|location|companyID|company|entreprise|accommodationID|accommodation|bien|logement)\s*(?:(?:#|:)?\s*(\d+)|\((\d+)\))/gi,fe=/^\s*(?:[-•]\s*)?(contactID|contact|rentalID|rental|location|companyID|company|entreprise|accommodationID|accommodation|bien|logement)\s*(?:#|:)?\s*(\d+)(?:\s+[—-]\s*(.*))?$/i,be=/^\s*(bien|logement|accommodation|accommodationID|contact|contactID)\s*#(\d+)\s{2,}(.*)/i,ve=/^\s*[-•]?\s*(.+?)\s+[—-]\s*(contactID|contact)\s*(?:#|:)?\s*(\d+)\s*$/i,xe=/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/gi,we=/\+?\d[\d\s().-]{5,}\d/g,S={accommodationID:{label:"biens",slug:"biens"},contactID:{label:"contacts",slug:"contacts"},rentalID:{label:"locations",slug:"locations"},companyID:{label:"entreprises",slug:"entreprises"}},ye="ialpha-input",ct='<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 2 11 13"/><path d="m22 2-7 20-4-9-9-4z"/></svg>',pt='<svg viewBox="0 0 24 24" fill="currentColor"><rect x="7" y="7" width="10" height="10" rx="2"/></svg>',ht=typeof HTMLElement>"u"?class{}:HTMLElement;function O(o,t){if(!o)return t;try{const e=JSON.parse(o);return Array.isArray(e)?e:t}catch{return t}}function w(o,t=!0){if(o==null)return t;if(o===""||o===!0)return!0;if(o===!1)return!1;const e=String(o).trim().toLowerCase();return["false","0","no","off"].includes(e)?!1:["true","1","yes","on"].includes(e)?!0:t}function ut(o,t){const e=Number.parseInt(o,10);return Number.isFinite(e)&&e>0?e:t}function ke(o){try{return typeof localStorage>"u"?null:localStorage.getItem(o)}catch{return null}}function y(o){return typeof structuredClone=="function"?structuredClone(o):JSON.parse(JSON.stringify(o))}function Ce(o){return String(o??"").trim()||null}function gt(o){if(!o||typeof o!="object")return null;const t=Number(o.left),e=Number(o.top);return!Number.isFinite(t)||!Number.isFinite(e)?null:{left:t,top:e}}function mt(o){return["normal","fullscreen"].includes(o)?o:null}function W(o,t,e,n){const i=typeof window<"u"?window.innerWidth:1024,s=typeof window<"u"?window.innerHeight:768,r=8;return{left:Math.round(Math.min(Math.max(r,o),Math.max(r,i-e-r))),top:Math.round(Math.min(Math.max(r,t),Math.max(r,s-n-r)))}}function Ae(o="floating"){const t=typeof window<"u"?window.innerWidth:1024,e=typeof window<"u"?window.innerHeight:768,n=t<=760?12:24,i=t<=760?Math.max(300,t-24):420,s=o==="external"?Math.min(680,e-96):Math.min(600,e-150),r=o==="external"?72:e-s-(t<=760?80:100);return W(t-i-n,r,i,s)}function l(o){return String(o??"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#039;")}function $(o,t=34){const e=String(o??"").replace(/\s+/g," ").trim();return e.length<=t?e:`${e.slice(0,Math.max(0,t-1)).trimEnd()}…`}function Se(o){const t=String(o??"").replace(/\s+/g," ").trim();return t?`${t.charAt(0).toLocaleUpperCase("fr-FR")}${t.slice(1)}`:""}function V(o,t=34){return $(Se(o),t)}function T(o){try{const t=typeof window<"u"?window.location.href:"https://localhost/",e=new URL(o,t);return["http:","https:","mailto:","tel:"].includes(e.protocol)}catch{return!1}}function _(o){return ge[String(o??"").toLowerCase()]||null}function I(o){return!o||typeof o!="object"?{}:Object.fromEntries(Object.entries(o).filter(([,t])=>typeof t=="function"||typeof t=="string"))}function K(o,t,e){const n=o==null?void 0:o[t];return typeof n=="function"?n(e,t):typeof n=="string"?n.replaceAll(":id",e).replaceAll("{id}",e):""}function ft(o,t){return`${String(o??"").trim()} #${t}`}function Q(o,t,e,n,i={},s="entityLink"){const r=i.entityLinkTarget==="_blank"?"_blank":"_self",a=r==="_blank"?' rel="noopener noreferrer"':"";return`<a class="${s} ${s}--${l(e)}" href="${l(n)}" target="${r}"${a} data-entity-type="${l(e)}" data-entity-id="${l(t)}">${l(ft(o,t))}</a>`}function L(o){const t=o.match(fe);if(t){const[,n,i,s]=t;return{label:n,id:i,type:_(n),title:(s||"").trim()}}const e=o.match(ve);if(e){const[,n,i,s]=e;return{label:i,id:s,type:_(i),title:n.trim()}}return null}function z(o){return L(o)!==null}function bt(o){const t=o.match(be);if(!t)return null;const[,e,n,i]=t;return{label:e,id:n,type:_(e),detail:i.trim()}}function Me(o){const t=o.match(/^(.*?)(\d{2}\/\d{2}\/\d{4}.*)$/s);return t?{status:t[1].replace(/\s*[-–]\s*$/,"").trim(),meta:t[2].trim()}:{status:o.trim(),meta:null}}function Ee(o){return String(o??"").replace(/[^\d+]/g,"")}function $e(o){const t=String(o??""),e=[];for(const r of t.matchAll(xe))e.push({start:r.index??0,end:(r.index??0)+r[0].length,href:`mailto:${r[0]}`,value:r[0]});if(/^\s*📞/.test(t)||/\b(tel|téléphone|telephone|phone)\b/i.test(t))for(const r of t.matchAll(we)){const a=Ee(r[0]);a&&e.push({start:r.index??0,end:(r.index??0)+r[0].length,href:`tel:${a}`,value:r[0]})}e.sort((r,a)=>r.start-a.start);let i="",s=0;for(const r of e)r.start<s||(i+=l(t.slice(s,r.start)),i+=`<a class="entityCardMetaLink" href="${l(r.href)}">${l(r.value)}</a>`,s=r.end);return i+=l(t.slice(s)),i}function Pe(o,t){const e=String(t??"").trim();return e?o!=="contactID"?l(e):e.split("|").map(n=>$e(n.trim())).join(" | "):""}function Te(o,t={}){const e=o.type?K(t.entityLinks,o.type,o.id):"",n=e&&T(e)?Q(o.label,o.id,o.type,e,t,"entityCardLink"):`<span class="entityCardLink entityCardLink--${l(o.type||"")}">${l(`${o.label} #${o.id}`)}</span>`,i=o.type==="contactID"?"entityCardName":"entityCardAddress",s=o.detail?`<span class="${i}">${l(o.detail)}</span>`:"";return`<div class="entityCardSubCard entityCardSubCard--${l(o.type||"")}">${n}${s}</div>`}function Ie(o,t,e,n={}){typeof e=="object"&&!Array.isArray(e)&&e!==null&&!n.entityLinks&&(n=e,e=[]);const i=L(o);if(!i)return null;const{label:s,id:r,type:a,title:d}=i,c=a?K(n.entityLinks,a,r):"";if(!a||!c||!T(c))return null;const{status:p,meta:h}=Me(d),u=t||h,f=Array.isArray(e)?e.map(k=>Te(k,n)).join(""):"";return`
    <div class="entityCard entityCard--${l(a)}">
      <div class="entityCardMain">
        ${Q(s,r,a,c,n,"entityCardLink")}
        <span class="entityCardTitle">${l(p)}</span>
      </div>
      ${u?`<div class="entityCardMeta">${Pe(a,u)}</div>`:""}
      ${f}
    </div>
  `}function vt(o,t){const e=bt(o);if(e)return e;if(t==="rentalID"){const n=L(o);if(n&&(n.type==="accommodationID"||n.type==="contactID"))return{label:n.label,id:n.id,type:n.type,detail:n.title}}return null}function Le(o,t={}){const e=o.split(`
`),n=[];let i=0;for(;i<e.length;){const s=e[i];if(!z(s)){s.trim()&&n.push(`<div class="entityCardTextLine">${G(s,t)}</div>`),i+=1;continue}const r=L(s);i+=1;let a="";for(;i<e.length&&!e[i].trim();)i+=1;const d=e[i]||"";d.trim()&&!z(d)&&!bt(d)&&(a=d,i+=1);const c=[];for(;i<e.length;){if(!e[i].trim()){const u=e[i+1]||"";if(vt(u,r==null?void 0:r.type)){i+=1;continue}break}const h=vt(e[i],r==null?void 0:r.type);if(!h)break;c.push(h),i+=1}const p=Ie(s,a,c,t);if(p){n.push(p);continue}n.push(`<div class="entityCardTextLine">${G(s,t)}</div>`)}return`<div class="entityCardList">${n.join("")}</div>`}function J(o){const e=F(o).split(`
`),n=[];let i=0;for(;i<e.length;){const s=e[i],r=L(s);if(!r){i+=1;continue}const a=e[i+1]||"",d=z(a),c=a.trim()&&!d?a.trim():"",p=r.type||r.label,h=Re(c,p),u=xt(r.title),f=p==="accommodationID";n.push({type:p,id:r.id,libelle:ft(r.label,r.id),nom:f?"":u,adresse:f?u:h.adresse,surfaceM2:h.surfaceM2,etage:h.etage,loyerMensuel:h.loyerMensuel,chargesMensuelles:h.chargesMensuelles,email:h.email,telephone:h.telephone,details:h.details}),i+=c?2:1}return n}function xt(o){return String(o??"").replace(/[\u{1F300}-\u{1FAFF}\u{2600}-\u{27BF}\uFE0F]/gu,"").replace(/\s+/g," ").trim()}function Re(o,t=""){const e={surfaceM2:"",etage:"",loyerMensuel:"",chargesMensuelles:"",email:"",telephone:"",adresse:"",details:""},n=String(o??"").split("|").map(s=>s.trim()).filter(Boolean),i=[];for(const s of n){const r=xt(s);if(!r)continue;let a=!1;const d=r.match(/(\d+(?:[,.]\d+)?)\s*m²/i);d&&!e.surfaceM2&&(e.surfaceM2=`${d[1]} m²`,a=!0);const c=r.match(/(?:étage|etage)\s*([^\s,;]+)/i);c&&!e.etage&&(e.etage=c[1],a=!0);const p=r.match(/\(charges\s*:\s*([^)]+)\)/i);p&&!e.chargesMensuelles&&(e.chargesMensuelles=p[1].trim(),a=!0),/€\s*\/\s*mois/i.test(r)&&!e.loyerMensuel&&(e.loyerMensuel=r.replace(/\s*\(charges\s*:\s*[^)]+\)\s*/i,"").trim(),a=!0);const h=r.match(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/i);h&&!e.email&&(e.email=h[0],a=!0);const u=r.match(/(?:\+|00)?\d[\d\s().-]{5,}\d/);u&&!e.telephone&&(e.telephone=u[0].replace(/\s+/g," ").trim(),a=!0),/^(?:adresse\s*:?\s*)/i.test(r)&&!e.adresse&&(e.adresse=r.replace(/^(?:adresse\s*:?\s*)/i,"").trim(),a=!0),!a&&["contactID","companyID"].includes(t)&&!e.adresse&&(e.adresse=r,a=!0),a||i.push(r)}return e.details=i.join(" | "),e}function De(o){const t=String(o??"");return/[",\n\r;]/.test(t)?`"${t.replaceAll('"','""')}"`:t}function Be(o){const t=["type","id","libelle","nom","adresse","surfaceM2","etage","loyerMensuel","chargesMensuelles","email","telephone","details"];return[t.join(";"),...o.map(e=>t.map(n=>De(e[n])).join(";"))].join(`
`)}function wt(o=[]){const t=[...new Set(o.map(e=>e.type).filter(Boolean))];return t.length===1&&S[t[0]]?S[t[0]]:{label:"données",slug:"donnees"}}function Oe(o=[]){const t=[...new Set(o.map(e=>e.type).filter(e=>S[e]))];if(t.length<=1){const e=t[0]||"",n=e?S[e]:wt(o);return[{type:e,...n}]}return[{type:"",label:"tout",slug:"donnees"},...t.map(e=>({type:e,...S[e]}))]}function _e(o=[],t=""){return t?o.filter(e=>e.type===t):o}function G(o,t={}){const e=F(o);if(t.enableEntityLinks===!1)return l(e);const n=I(t.entityLinks);if(Object.keys(n).length===0)return l(e);let i="",s=0;for(const r of e.matchAll(me)){const[a,d,c,p]=r,h=c||p,u=r.index??0,f=_(d),k=f?K(n,f,h):"";!f||!k||!T(k)||(i+=l(e.slice(s,u)),i+=Q(d,h,f,k,t),s=u+a.length)}return i+=l(e.slice(s)),i}function F(o){return yt(o).replace(/\r\n/g,`
`).replace(/([^\n])\s*(?=Bien\s+#\d+)/g,`$1
`).replace(/\*\*([^*\n]+)\*\*/g,"$1").replace(/__([^_\n]+)__/g,"$1").replace(/(^|[^*])\*([^*\n]+)\*/g,"$1$2").replace(/(^|[^_])_([^_\n]+)_/g,"$1$2").replace(/^\n/,"")}function ze(o){return l(F(o))}function Y(o,t={}){const e=F(o),n=I(t.entityLinks);return t.enableEntityLinks===!1||Object.keys(n).length===0?l(e):e.split(`
`).some(i=>z(i))?Le(e,{...t,entityLinks:n}):G(e,{...t,entityLinks:n})}function yt(o){return String(o??"").replace(/\b(en|de|des|du|au|aux|sur|pour|avant|apres|après|depuis)(?=\d{4}\b)/gi,"$1 ").replace(/(\d)(?=(?:logements?|locations?|biens?|contacts?|appartements?|maisons?|dossiers?|contrats?|factures?|requ[eê]tes?)\b)/gi,"$1 ")}function g(o){const t={chat:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a4 4 0 0 1-4 4H8l-5 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/></svg>',send:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 2 11 13"/><path d="m22 2-7 20-4-9-9-4z"/></svg>',close:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M18 6 6 18M6 6l12 12"/></svg>',minimize:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M5 12h14"/></svg>',fullscreen:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M8 3H5a2 2 0 0 0-2 2v3"/><path d="M21 8V5a2 2 0 0 0-2-2h-3"/><path d="M3 16v3a2 2 0 0 0 2 2h3"/><path d="M16 21h3a2 2 0 0 0 2-2v-3"/></svg>',normal:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 3v4a2 2 0 0 1-2 2H3"/><path d="M15 3v4a2 2 0 0 0 2 2h4"/><path d="M9 21v-4a2 2 0 0 0-2-2H3"/><path d="M15 21v-4a2 2 0 0 1 2-2h4"/></svg>',plus:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M12 5v14M5 12h14"/></svg>',dots:'<svg viewBox="0 0 24 24" fill="currentColor"><circle cx="12" cy="5" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="12" cy="19" r="1.8"/></svg>',chevronDown:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m6 9 6 6 6-6"/></svg>',chevronUp:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m18 15-6-6-6 6"/></svg>',check:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>',search:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>',sidebar:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><rect x="3.5" y="3.5" width="17" height="17" rx="3"/><path d="M9 4v16"/><path d="M6.2 8h.01"/><path d="M6.2 12h.01"/></svg>',message:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a4 4 0 0 1-4 4H7l-4 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/></svg>',robot:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="5" y="8" width="14" height="11" rx="3"/><path d="M12 8V4"/><path d="M9 4h6"/><path d="M8.5 13h.01"/><path d="M15.5 13h.01"/><path d="M10 16h4"/></svg>',lightbulb:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 14c.2-1 .7-1.7 1.4-2.5A4.8 4.8 0 1 0 8 8.3c0 1.2.4 2.3 1.3 3.2.7.8 1.2 1.5 1.4 2.5"/><path d="M9 18h6"/><path d="M10 22h4"/></svg>',copy:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',trash:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v5M14 11v5"/></svg>',archive:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 8v13H3V8"/><path d="M1 3h22v5H1z"/><path d="M10 12h4"/></svg>',unarchive:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 8v13H3V8"/><path d="M1 3h22v5H1z"/><path d="m9 14 3-3 3 3"/><path d="M12 11v7"/></svg>',edit:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z"/></svg>',spark:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l1.8 5.2L19 10l-5.2 1.8L12 17l-1.8-5.2L5 10l5.2-1.8Z"/><path d="M19 15l.8 2.2L22 18l-2.2.8L19 21l-.8-2.2L16 18l2.2-.8Z"/></svg>',retry:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 12a9 9 0 1 0 3-6.7"/><path d="M3 3v6h6"/></svg>',thumbsUp:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M7 10v12"/><path d="M15 5.9 14 10h5.8a2 2 0 0 1 2 2.3l-1.3 7a2 2 0 0 1-2 1.7H7"/><path d="M7 10H3v12h4"/><path d="M14 10V4a2 2 0 0 0-2-2l-5 8"/></svg>',thumbsDown:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17 14V2"/><path d="M9 18.1 10 14H4.2a2 2 0 0 1-2-2.3l1.3-7A2 2 0 0 1 5.5 3H17"/><path d="M17 14h4V2h-4"/><path d="M10 14v6a2 2 0 0 0 2 2l5-8"/></svg>',external:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 3h6v6"/><path d="M10 14 21 3"/><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/></svg>',file:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/></svg>',export:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3v12"/><path d="m7 10 5 5 5-5"/><path d="M5 21h14"/><path d="M7 17H5a2 2 0 0 0-2 2v2"/><path d="M17 17h2a2 2 0 0 1 2 2v2"/></svg>',braces:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M8 4H7a3 3 0 0 0-3 3v2a2 2 0 0 1-2 2 2 2 0 0 1 2 2v4a3 3 0 0 0 3 3h1"/><path d="M16 4h1a3 3 0 0 1 3 3v2a2 2 0 0 0 2 2 2 2 0 0 0-2 2v4a3 3 0 0 1-3 3h-1"/></svg>',stop:'<svg viewBox="0 0 24 24" fill="currentColor"><rect x="7" y="7" width="10" height="10" rx="2"/></svg>'};return t[o]||t.chat}function m(){return new Date().toISOString()}function Fe(o){if(!o)return"";try{return new Intl.DateTimeFormat("fr-FR",{day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"}).format(new Date(o))}catch{return""}}function kt(o){if(!o)return"";try{return new Intl.DateTimeFormat("fr-FR",{hour:"2-digit",minute:"2-digit"}).format(new Date(o))}catch{return""}}function Ne(o=new Date){try{return o.toISOString().replace(/[:.]/g,"-").slice(0,19)}catch{return"export"}}function qe(o,t,e){if(typeof document>"u"||typeof Blob>"u"||typeof URL>"u")throw new Error("Download is not available in this environment");const n=new Blob([t],{type:e}),i=URL.createObjectURL(n),s=document.createElement("a");s.href=i,s.download=o,s.style.display="none",document.body.appendChild(s),s.click(),s.remove(),URL.revokeObjectURL(i)}function Ct(o){if(!o)return"";const t=new Date(o).getTime();if(!Number.isFinite(t))return"";const e=Math.max(0,Math.floor((Date.now()-t)/1e3));if(e<60)return"maint.";const n=Math.floor(e/60);if(n<60)return`${n} min`;const i=Math.floor(n/60);if(i<24)return`${i} h`;const s=Math.floor(i/24);if(s<30)return`${s} j`;const r=Math.floor(s/30);return r<12?`${r} mois`:`${Math.floor(r/12)} an`}function je(o){const t=Math.max(0,Math.floor(Number(o||0)/1e3)),e=Math.floor(t/60),n=t%60;return e>0?`${e}m ${n}s`:`${n}s`}function Z(o){if(!(o!=null&&o.startedAt))return"";const t=new Date(o.startedAt).getTime(),e=o.completedAt?new Date(o.completedAt).getTime():Date.now();return!Number.isFinite(t)||!Number.isFinite(e)||e<t?"":je(e-t)}function X(o){return`${o}-${Date.now()}-${Math.random().toString(36).slice(2,9)}`}function At(o){const t=o.trim().replace(/\s+/g," ");return t.length<=42?t:`${t.slice(0,39)}...`}function St(o){return Ue(String(o??"").trim().replace(/\s+/g," "))}function He(o,t=500){const e=St(o);return e.length<=t?e:`${e.slice(0,t)}...`}function Ue(o){return String(o??"").replace(/\b(en|de|des|du|au|aux|sur|pour|avant|apres|après|depuis)(?=\d{4}\b)/gi,"$1 ").replace(/(\d)(?=(?:logements?|locations?|biens?|contacts?|appartements?|maisons?|dossiers?|contrats?|factures?|requ[eê]tes?|deals?|baux)\b)/gi,"$1 ").replace(/([a-zà-ÿ])(?=\d{4}\b)/gi,"$1 ").replace(/([?!.,;:])(?=\S)/g,"$1 ").replace(/\s+/g," ").trim()}function R(o){return String(o??"").trim().toLowerCase().replace(/\s+/g," ").replace(/[.!?,;:]+$/g,"").trim()}function We(o){if(!o||typeof o!="object")return null;const t=(i,s,r)=>o[i]??o[s]??r,e=t("tables","Tables",[]),n=t("timings","Timings",{});return{originalPrompt:t("originalPrompt","OriginalPrompt",""),resolvedPrompt:t("resolvedPrompt","ResolvedPrompt",""),usesContext:!!t("usesContext","UsesContext",!1),contextConfidence:Number(t("contextConfidence","ContextConfidence",0))||0,contextReason:t("contextReason","ContextReason",""),contextResolverModel:t("contextResolverModel","ContextResolverModel",""),tables:Array.isArray(e)?e.map(i=>({name:i.name??i.Name??"",score:Number(i.score??i.Score??0)||0,keywordMatch:!!(i.keywordMatch??i.KeywordMatch??!1)})):[],sql:t("sql","Sql",""),timings:n&&typeof n=="object"?n:{},wallClockMs:Number(t("wallClockMs","WallClockMs",0))||0,model:t("model","Model",""),inputTokens:Number(t("inputTokens","InputTokens",0))||0,outputTokens:Number(t("outputTokens","OutputTokens",0))||0,costUsd:Number(t("costUsd","CostUsd",0))||0,executionError:t("executionError","ExecutionError",""),hallucinated:Array.isArray(t("hallucinated","Hallucinated",[]))?t("hallucinated","Hallucinated",[]):[]}}function Ve(o){return!o||typeof o!="object"?"":Object.entries(o).map(([t,e])=>`${t}: ${e}ms`).join(`
`)}function N(o){const t=R(o);return t.startsWith("resume ta reponse precedente")||t.startsWith("résume ta réponse précédente")||t.startsWith("approfondis la reponse precedente")||t.startsWith("approfondis la réponse précédente")}function Mt(o){const t=new Set,e=[];return o.forEach(n=>{const i=String(n??"").trim(),s=R(i);!i||t.has(s)||(t.add(s),e.push(i))}),e}function Ke(o){const t=String(o??"").toLowerCase();return/je ne suis pas en mesure|je suis specialise|je suis spécialisé|hors perimetre|hors périmètre|je ne peux pas repondre|je ne peux pas répondre/.test(t)}function Et(o){const t=String(o??"");return/^iAlpha API error \d{3}/i.test(t)||/Microsoft\.[\w.]+Exception/i.test(t)||/--- End of stack trace/i.test(t)||/\bat\s+[\w.<>`]+\(/.test(t)||/HEADERS\s*====/i.test(t)}function Qe(o){const t=new Error("Technical backend error.");return t.detail=String(o??""),t.isTechnicalPayload=!0,t}function Je(o){const t=String(o??"");return t.length<=48?[t]:t.match(/\S+\s*/g)||[t]}function Ge(o){return new Promise(t=>setTimeout(t,o))}function Ye(o){var t;return(o==null?void 0:o.detail)||(o==null?void 0:o.body)||((t=o==null?void 0:o.cause)==null?void 0:t.message)||(o==null?void 0:o.stack)||(o==null?void 0:o.message)||String(o||"Erreur inconnue")}function Ze(o){const t=o==null?void 0:o.status;return t===401||t===403?"Votre session a expire. Reconnectez-vous puis relancez la demande.":t===429?"Trop de demandes ont ete envoyees. Reessayez dans quelques instants.":t>=500||o!=null&&o.isTechnicalPayload?"Le service a rencontre une erreur interne. Vous pouvez relancer la demande.":(o==null?void 0:o.name)==="NetworkError"?"Impossible de joindre le service pour le moment.":(o==null?void 0:o.name)==="TimeoutError"?"La demande a pris trop de temps. Vous pouvez reessayer.":"Desole, une erreur s'est produite. Vous pouvez reessayer."}function Xe(o){const t=o==null?void 0:o.status;return t>=500||o!=null&&o.isTechnicalPayload?"Erreur du service":t===401||t===403?"Session expiree":t===429?"Limite atteinte":(o==null?void 0:o.name)==="TimeoutError"?"Delai depasse":(o==null?void 0:o.name)==="NetworkError"?"Service indisponible":"Erreur"}function $t(o,t){for(let e=o.length-1;e>=0;e-=1)if(t(o[e],e))return e;return-1}class tt extends ht{static get observedAttributes(){return["base-url","token","api-key","title","chat-title","subtitle","placeholder","launcher-label","launcher-variant","launcher-placement","assistant-icon","assistant-avatar-url","welcome-title","welcome-text","storage-key","primary-color","secondary-color","suggestions","agents","debug","enable-dynamic-suggestions","send-on-suggestion-click","max-dynamic-suggestions","enable-conversation-context","max-conversation-context-turns","enable-prompt-enrichment","default-prompt-constraints","enable-out-of-scope-suggestions","show-frequent-in-sidebar","show-composer-insights","show-work-summary","show-advanced-response-actions","enable-entity-links","entity-link-target","persist-window-state","internal-user-id","mode","embedded"]}constructor(){super(),this.attachShadow&&this.attachShadow({mode:"open"}),this.windowState="hidden",this.conversations=[],this.activeConversationId=null,this._selectedAgent="mistral",this.isLoading=!1,this.status="",this.abortController=null,this.activeMenuConversationId=null,this.activeMenuPosition=null,this.conversationDropdownOpen=!1,this.agentMenuOpen=!1,this.activeFeedbackMessageId=null,this.activeExportMessageId=null,this.composerPanelOpen=!1,this.composerValue="",this.dialog=null,this.callbacks={},this.conversationSearchQuery="",this.editingMessageId=null,this.promptStats={},this.feedback=[],this.userPreferences={sendOnSuggestionClick:!1},this.selectedPromptEnrichments=[],this.showArchivedConversations=!1,this.recentPromptsOpen=!1,this.sidebarCollapsed=!1,this.processingTimer=null,this.titleOverride=null,this.windowPosition=null,this.persistedWindowState="normal",this.runtimeConfig={},this.dragState=null,this.suppressNextClick=!1,this.suppressClickHandler=null,this.suppressClickTimer=null,this.dragMoveHandler=null,this.dragEndHandler=null,this.thinkingPhrases=[]}connectedCallback(){this.absorbNativeTitleAttribute(),this.isEmbedded&&this.windowState==="hidden"&&(this.windowState="normal"),this.loadState(),this.render()}disconnectedCallback(){this.abort(),this.stopProcessingTimer(),this.stopWindowDrag(),this.clearSuppressedClick()}attributeChangedCallback(t,e,n){t==="title"&&n!==null&&e!==n&&this.absorbNativeTitleAttribute(),this.isConnected&&this.render()}absorbNativeTitleAttribute(){if(typeof this.getAttribute!="function")return;const t=this.getAttribute("title");t!==null&&(this.titleOverride=t,this.removeAttribute("title"))}get config(){const t=i=>typeof this.getAttribute=="function"?this.getAttribute(i):null,e=i=>typeof this.hasAttribute=="function"?this.hasAttribute(i):!1,n=this.runtimeConfig||{};return{baseUrl:t("base-url")||te,token:t("token")||ke("token")||void 0,apiKey:t("api-key")||void 0,title:t("chat-title")||this.titleOverride||ne,subtitle:t("subtitle")||ie,placeholder:t("placeholder")||oe,launcherLabel:t("launcher-label")||se,launcherVariant:t("launcher-variant")||"bubble",launcherPlacement:t("launcher-placement")||"floating",assistantIcon:t("assistant-icon")||"chat",assistantAvatarUrl:t("assistant-avatar-url")||void 0,welcomeTitle:t("welcome-title")||ae,welcomeText:t("welcome-text")||re,storageKey:t("storage-key")||ee,primaryColor:t("primary-color")||"#ee8a6a",secondaryColor:t("secondary-color")||"#0cb9c5",suggestions:O(t("suggestions"),le),agents:O(t("agents"),de),debug:e("debug")&&t("debug")!=="false",enableDynamicSuggestions:w(t("enable-dynamic-suggestions"),!0),sendOnSuggestionClick:w(t("send-on-suggestion-click"),this.userPreferences.sendOnSuggestionClick===!0),maxDynamicSuggestions:ut(t("max-dynamic-suggestions"),3),enableConversationContext:w(t("enable-conversation-context"),!0),maxConversationContextTurns:ut(t("max-conversation-context-turns"),4),enablePromptEnrichment:w(t("enable-prompt-enrichment"),!0),defaultPromptConstraints:O(t("default-prompt-constraints"),ce),enableOutOfScopeSuggestions:w(t("enable-out-of-scope-suggestions"),!0),showFrequentInSidebar:w(t("show-frequent-in-sidebar"),!1),showComposerInsights:w(t("show-composer-insights"),!1),showWorkSummary:w(t("show-work-summary"),!1),showAdvancedResponseActions:w(t("show-advanced-response-actions"),!1),enableEntityLinks:n.enableEntityLinks!==void 0?n.enableEntityLinks!==!1:w(t("enable-entity-links"),!0),entityLinks:I(n.entityLinks),entityLinkTarget:n.entityLinkTarget||t("entity-link-target")||"_self",persistWindowState:w(t("persist-window-state"),!1),internalUserID:Ce(n.internalUserID||n.internalUserId||t("internal-user-id")),mode:e("embedded")?"embedded":t("mode")||"floating",thinkingPhrases:Array.isArray(n.thinkingPhrases)?n.thinkingPhrases:O(t("thinking-phrases"),["En y réfléchissant...","Je me penche dessus...","Laissez-moi un instant...","Je cherche la réponse...","Je creuse la question..."])}}get isEmbedded(){return this.config.mode==="embedded"}get storageKey(){return`${this.config.storageKey}:state`}get activeConversation(){return this.conversations.find(t=>t.id===this.activeConversationId)||null}get selectedAgent(){var t,e;return this.normalizeAgentValue(((t=this.activeConversation)==null?void 0:t.selectedAgent)||this._selectedAgent||((e=this.config.agents[0])==null?void 0:e.value)||"mistral")}set selectedAgent(t){const e=this.normalizeAgentValue(t);this._selectedAgent=e,this.activeConversation&&(this.activeConversation.selectedAgent=e)}get messages(){var t;return((t=this.activeConversation)==null?void 0:t.messages)||[]}get visibleConversations(){return this.conversations.filter(t=>!t.archivedAt)}get archivedConversations(){return this.conversations.filter(t=>t.archivedAt)}get canCreateConversation(){const t=this.activeConversation;return this.scrollToBottom(),!t||t.messages.length>0}getState(){return{conversations:y(this.conversations),activeConversationId:this.activeConversationId,selectedAgent:this.selectedAgent,windowState:this.windowState,lastWindowState:this.persistedWindowState,sidebarCollapsed:this.sidebarCollapsed,promptStats:y(this.promptStats),feedback:y(this.feedback),userPreferences:y(this.userPreferences),windowPosition:this.windowPosition?{...this.windowPosition}:null}}setState(t={}){const e=t.selectedAgent!==void 0;return Array.isArray(t.conversations)&&(this.conversations=y(t.conversations)),t.activeConversationId!==void 0&&(this.activeConversationId=t.activeConversationId),e&&(this._selectedAgent=this.normalizeAgentValue(t.selectedAgent),this.activeConversation&&(this.activeConversation.selectedAgent=this._selectedAgent)),this.ensureConversationAgents(this._selectedAgent),t.windowState!==void 0&&!this.isEmbedded&&(this.windowState=t.windowState),t.lastWindowState!==void 0&&!this.isEmbedded&&(this.persistedWindowState=mt(t.lastWindowState)||this.persistedWindowState),t.sidebarCollapsed!==void 0&&(this.sidebarCollapsed=!!t.sidebarCollapsed),t.promptStats&&typeof t.promptStats=="object"&&(this.promptStats=y(t.promptStats)),Array.isArray(t.feedback)&&(this.feedback=y(t.feedback)),t.userPreferences&&typeof t.userPreferences=="object"&&(this.userPreferences={...this.userPreferences,...y(t.userPreferences)}),t.windowPosition!==void 0&&!this.isEmbedded&&(this.windowPosition=gt(t.windowPosition)),this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}),this}getConversations(){return y(this.conversations)}getActiveConversation(){return this.activeConversation?y(this.activeConversation):null}searchConversations(t="",e={}){const n=t.trim().toLowerCase(),i=e.includeArchived===!0;return this.conversations.filter(s=>i||!s.archivedAt).filter(s=>{if(!n)return!0;const r=s.title||"",a=Array.isArray(s.messages)?s.messages.map(d=>d.content||"").join(" "):"";return`${r} ${a}`.toLowerCase().includes(n)}).map(s=>y(s))}setToken(t){t?this.setAttribute("token",t):this.removeAttribute("token")}setConfig(t={}){return Object.entries({baseUrl:"base-url",token:"token",apiKey:"api-key",title:"chat-title",subtitle:"subtitle",placeholder:"placeholder",launcherLabel:"launcher-label",launcherVariant:"launcher-variant",launcherPlacement:"launcher-placement",assistantIcon:"assistant-icon",assistantAvatarUrl:"assistant-avatar-url",welcomeTitle:"welcome-title",welcomeText:"welcome-text",storageKey:"storage-key",primaryColor:"primary-color",secondaryColor:"secondary-color",debug:"debug",enableDynamicSuggestions:"enable-dynamic-suggestions",sendOnSuggestionClick:"send-on-suggestion-click",maxDynamicSuggestions:"max-dynamic-suggestions",enablePromptEnrichment:"enable-prompt-enrichment",showFrequentInSidebar:"show-frequent-in-sidebar",showComposerInsights:"show-composer-insights",enableOutOfScopeSuggestions:"enable-out-of-scope-suggestions",showWorkSummary:"show-work-summary",showAdvancedResponseActions:"show-advanced-response-actions",enableEntityLinks:"enable-entity-links",entityLinkTarget:"entity-link-target",persistWindowState:"persist-window-state",mode:"mode",thinkingPhrases:"thinking-phrases"}).forEach(([n,i])=>{t[n]!==void 0&&this.setAttribute(i,t[n])}),t.suggestions&&this.setAttribute("suggestions",JSON.stringify(t.suggestions)),t.agents&&this.setAttribute("agents",JSON.stringify(t.agents)),t.defaultPromptConstraints&&this.setAttribute("default-prompt-constraints",JSON.stringify(t.defaultPromptConstraints)),t.embedded!==void 0&&(t.embedded?this.setAttribute("embedded",""):this.removeAttribute("embedded")),t.entityLinks!==void 0&&(this.runtimeConfig={...this.runtimeConfig,entityLinks:I(t.entityLinks)}),t.enableEntityLinks!==void 0&&(this.runtimeConfig={...this.runtimeConfig,enableEntityLinks:t.enableEntityLinks!==!1}),t.entityLinkTarget!==void 0&&(this.runtimeConfig={...this.runtimeConfig,entityLinkTarget:t.entityLinkTarget==="_blank"?"_blank":"_self"}),t.thinkingPhrases!==void 0&&(this.runtimeConfig={...this.runtimeConfig,thinkingPhrases:Array.isArray(t.thinkingPhrases)?t.thinkingPhrases:[]}),t.callbacks&&(this.callbacks={...this.callbacks,...t.callbacks}),this.render(),this}updateConfig(t={}){return this.setConfig(t),this}configure(t={}){return this.setConfig(t)}emit(t,e={}){var a,d,c;const n={...e,chatbot:this};typeof this.dispatchEvent=="function"&&typeof CustomEvent<"u"&&this.dispatchEvent(new CustomEvent(`ialpha:${t}`,{detail:n,bubbles:!0,composed:!0}));const i=ue[t]||`on${t.charAt(0).toUpperCase()}${t.slice(1)}`,s=`on${t.charAt(0).toUpperCase()}${t.slice(1)}`,r=((a=this.callbacks)==null?void 0:a[t])||((d=this.callbacks)==null?void 0:d[i])||((c=this.callbacks)==null?void 0:c[s]);typeof r=="function"&&r(n,this)}open(){if(this.activeConversationId||this.createConversation(),this.windowState=this.config.persistWindowState&&!this.isEmbedded?this.persistedWindowState:"normal",!this.windowPosition){const t=typeof this.getAttribute=="function"?this.config.launcherPlacement:"floating";this.windowPosition=Ae(t)}this.persistState(),this.render(),this.scrollToBottom(),this.emit("open",{conversation:this.activeConversation})}close(){if(this.abort(),this.isEmbedded){this.windowState="normal",this.render(),this.emit("close",{conversation:this.activeConversation});return}this.windowState="hidden",this.persistState(),this.render(),this.emit("close",{conversation:this.activeConversation})}minimize(){this.isEmbedded||(this.windowState="hidden",this.persistState(),this.render(),this.emit("minimize",{conversation:this.activeConversation}))}toggleFullscreen(){this.isEmbedded||(this.windowState=this.windowState==="fullscreen"?"normal":"fullscreen",this.persistedWindowState=this.windowState,this.sidebarCollapsed=!1,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.persistState(),this.render(),this.emit("fullscreen",{state:this.windowState}))}toggleSidebar(){this.windowState==="fullscreen"&&(this.sidebarCollapsed=!this.sidebarCollapsed,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render(),this.emit("sidebar",{collapsed:this.sidebarCollapsed}))}getRootPositionStyle(){if(!this.windowPosition||this.windowState==="hidden"||this.windowState==="fullscreen"||this.isEmbedded)return"";const t=typeof window<"u"?window.innerWidth:1024,e=typeof window<"u"?window.innerHeight:768,n=t<=760?Math.max(300,t-24):420,i=this.config.launcherPlacement==="external"?Math.min(680,e-96):Math.min(600,e-150),s=W(this.windowPosition.left,this.windowPosition.top,n,i);return this.windowPosition=s,`left: ${Math.round(s.left)}px; top: ${Math.round(s.top)}px; right: auto; bottom: auto;`}startWindowDrag(t){var r,a,d,c;if(this.isEmbedded||this.windowState==="fullscreen"||t.button!==0||typeof document>"u"||(a=(r=t.target)==null?void 0:r.closest)!=null&&a.call(r,".headerActions, input, textarea, select, a, details, summary"))return;t.preventDefault();const e=(d=this.shadowRoot)==null?void 0:d.querySelector(".root"),n=(c=this.shadowRoot)==null?void 0:c.querySelector(".window");if(!e||!n||!e.getBoundingClientRect||!n.getBoundingClientRect)return;const i=e.getBoundingClientRect(),s=n.getBoundingClientRect();this.dragState={startX:t.clientX,startY:t.clientY,left:i.left,top:i.top,width:s.width,height:s.height,moved:!1},this.windowPosition={left:Math.round(i.left),top:Math.round(i.top)},e.style.left=`${this.windowPosition.left}px`,e.style.top=`${this.windowPosition.top}px`,e.style.right="auto",e.style.bottom="auto",this.dragMoveHandler=p=>this.moveWindowDrag(p),this.dragEndHandler=()=>this.stopWindowDrag(!0),document.addEventListener("pointermove",this.dragMoveHandler),document.addEventListener("pointerup",this.dragEndHandler,{once:!0})}moveWindowDrag(t){var r;if(!this.dragState)return;const e=t.clientX-this.dragState.startX,n=t.clientY-this.dragState.startY;(Math.abs(e)>3||Math.abs(n)>3)&&(this.dragState.moved=!0);const i=W(this.dragState.left+e,this.dragState.top+n,this.dragState.width,this.dragState.height);this.windowPosition=i;const s=(r=this.shadowRoot)==null?void 0:r.querySelector(".root");s&&(s.style.left=`${i.left}px`,s.style.top=`${i.top}px`,s.style.right="auto",s.style.bottom="auto")}stopWindowDrag(t=!1){var n;this.dragMoveHandler&&typeof document<"u"&&document.removeEventListener("pointermove",this.dragMoveHandler),this.dragMoveHandler=null,this.dragEndHandler=null;const e=!!((n=this.dragState)!=null&&n.moved);t&&e&&(this.persistState(),this.suppressDragEndClick()),this.dragState=null}clearSuppressedClick(){this.suppressNextClick=!1,this.suppressClickHandler&&typeof document<"u"&&document.removeEventListener("click",this.suppressClickHandler,!0),this.suppressClickTimer&&typeof clearTimeout=="function"&&clearTimeout(this.suppressClickTimer),this.suppressClickHandler=null,this.suppressClickTimer=null}suppressDragEndClick(){this.clearSuppressedClick(),this.suppressNextClick=!0,typeof document<"u"&&(this.suppressClickHandler=t=>{t.preventDefault(),t.stopPropagation(),this.clearSuppressedClick()},document.addEventListener("click",this.suppressClickHandler,{capture:!0,once:!0})),typeof setTimeout=="function"&&(this.suppressClickTimer=setTimeout(()=>this.clearSuppressedClick(),120))}abort(){this.abortController&&(this.abortController.abort(),this.abortController=null,this.stopProcessingTimer(),this.emit("abort",{conversation:this.activeConversation}))}getThinkingPhrase(t){const e=this.config.thinkingPhrases;return!e||e.length===0?"En réflexion":e[t%e.length]}startProcessingTimer(t){this.stopProcessingTimer(),typeof setInterval=="function"&&(this.processingTimer=setInterval(()=>{if(!(t!=null&&t.streaming)){this.stopProcessingTimer();return}this.updateProcessingTimerLabel(t)},1e3),this._thinkingPhraseIndex=0,this.thinkingPhrasesTimer=setInterval(()=>{t!=null&&t.streaming&&(this._thinkingPhraseIndex=(this._thinkingPhraseIndex||0)+1,this.updateThinkingPhrase(t,this._thinkingPhraseIndex))},3e3))}updateThinkingPhrase(t,e){var i;const n=[...((i=this.shadowRoot)==null?void 0:i.querySelectorAll('[data-ref="thinking-state"]'))||[]].find(s=>s.getAttribute("data-message-id")===t.id);n&&(n.textContent=this.getThinkingPhrase(e))}updateProcessingTimerLabel(t){var i;const n=[...((i=this.shadowRoot)==null?void 0:i.querySelectorAll('[data-ref="thinking-timer"]'))||[]].find(s=>s.getAttribute("data-message-id")===t.id);n&&(n.textContent=`Traitement en cours depuis ${Z(t)||"0s"}`)}updateStreamingMessageContent(t){var n;const e=[...((n=this.shadowRoot)==null?void 0:n.querySelectorAll('[data-ref="assistant-content"]'))||[]].find(i=>i.getAttribute("data-message-id")===t.id);return e?(e.innerHTML=Y(t.content,this.config),!0):!1}stopProcessingTimer(){this.processingTimer&&typeof clearInterval=="function"&&clearInterval(this.processingTimer),this.processingTimer=null,this.thinkingPhrasesTimer&&typeof clearInterval=="function"&&clearInterval(this.thinkingPhrasesTimer),this.thinkingPhrasesTimer=null,this._thinkingPhraseIndex=0}client(){const{baseUrl:t,token:e,apiKey:n}=this.config;return new dt({baseUrl:t,token:e,apiKey:n})}updatePromptStats(t){const e=R(t);if(!e||N(e))return null;const n=this.promptStats[e]||{count:0,positiveFeedback:0,negativeFeedback:0};return this.promptStats[e]={count:Number(n.count||0)+1,lastUsedAt:m(),positiveFeedback:Number(n.positiveFeedback||0),negativeFeedback:Number(n.negativeFeedback||0)},e}getTopPromptStats(t=3){return Object.entries(this.promptStats||{}).map(([e,n])=>({prompt:e,stats:n})).filter(({prompt:e})=>!N(e)&&e.length<=140).sort((e,n)=>{var s,r,a,d;const i=Number(((s=n.stats)==null?void 0:s.count)||0)-Number(((r=e.stats)==null?void 0:r.count)||0);return i!==0?i:new Date(((a=n.stats)==null?void 0:a.lastUsedAt)||0).getTime()-new Date(((d=e.stats)==null?void 0:d.lastUsedAt)||0).getTime()}).slice(0,t)}getDynamicSuggestions(){var s,r;const t=this.config;if(!t.enableDynamicSuggestions)return[];const e=this.getTopPromptStats(t.maxDynamicSuggestions).map(a=>a.prompt),n=((s=[...this.messages].reverse().find(a=>a.type==="user"))==null?void 0:s.originalPrompt)||((r=[...this.messages].reverse().find(a=>a.type==="user"))==null?void 0:r.content),i=Object.entries(this.promptStats||{}).filter(([,a])=>Number((a==null?void 0:a.positiveFeedback)||0)>0).sort((a,d)=>{var c,p;return Number(((c=d[1])==null?void 0:c.positiveFeedback)||0)-Number(((p=a[1])==null?void 0:p.positiveFeedback)||0)}).map(([a])=>a);return Mt([...e,n,...i,...t.suggestions]).filter(a=>!N(a)&&!a.includes(`
`)&&a.length<=140).slice(0,t.maxDynamicSuggestions)}buildConversationContext(t=4){const e=[],n=this.messages||[];for(let i=0;i<n.length;i+=1){const s=n[i];if(!s||s.type!=="user")continue;const r=s.originalPrompt||s.content||"";if(!r||N(R(r)))continue;const a=n.slice(i+1).find(d=>(d==null?void 0:d.type)==="assistant"&&!d.streaming&&d.content);e.push({role:"user",originalPrompt:r,rewrittenPrompt:s.rewrittenPrompt||s.finalPrompt||void 0,answerSummary:a!=null&&a.content?He(a.content,500):void 0})}return e.slice(-Math.max(0,Number(t)||0))}fillPrompt(t){var i;const e=(i=this.shadowRoot)==null?void 0:i.querySelector('[data-ref="input"]'),n=String(t??"");this.composerValue=n,e&&(e.value=n,e.focus({preventScroll:!0})),this.render(),this.restoreComposerFocus(n.length,n.length)}handleSuggestion(t){var n,i;const e=String(t??"").trim();if(e){if(this.messages.length===0||this.config.sendOnSuggestionClick){this.composerPanelOpen=!1,this.send(e);return}this.fillPrompt(e),this.composerPanelOpen=!1,(i=(n=this.shadowRoot)==null?void 0:n.querySelector(".composerInsights"))==null||i.remove()}}toggleComposerPanel(){this.isLoading||!this.canShowPromptEnrichmentMenu()||(this.composerPanelOpen=!this.composerPanelOpen,this.agentMenuOpen=!1,this.render())}toggleRecentPrompts(){this.getTopPromptStats(3).length!==0&&(this.recentPromptsOpen=!this.recentPromptsOpen,this.render())}canShowPromptEnrichmentMenu(){return this.config.enablePromptEnrichment&&!this.payloadModelIsString()&&this.composerValue.trim().length>0}togglePromptEnrichment(t){if(!t||!this.config.enablePromptEnrichment||this.isLoading||this.payloadModelIsString())return;const e=new Set(this.selectedPromptEnrichments);e.has(t)?e.delete(t):e.add(t),this.selectedPromptEnrichments=[...e],this.composerPanelOpen=!0,this.render()}buildFinalPrompt(t,e=[]){const n=String(t??"").trim();if(!this.config.enablePromptEnrichment||this.payloadModelIsString())return n;const i=e.map(r=>{var a;return(a=H.find(d=>d.id===r))==null?void 0:a.constraint}).filter(Boolean),s=Mt([...this.config.defaultPromptConstraints,...i]);return s.length===0?n:`${n}
Contraintes de reponse :
${s.map(r=>`- ${r}`).join(`
`)}`}createConversation(t="Nouvelle conversation"){if(!this.canCreateConversation)return this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render(),this.activeConversation;const e={id:X("conv"),title:t,selectedAgent:this.normalizeAgentValue(this.selectedAgent),messages:[],createdAt:m(),updatedAt:m()};return this.conversations.unshift(e),this.activeConversationId=e.id,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:e,conversations:this.conversations}),e}selectConversation(t){this.conversations.some(e=>e.id===t&&!e.archivedAt)&&(this.activeConversationId=t,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.persistState(),this.render(),this.scrollToBottom(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}))}getConversationMenuPosition(t){if(!(t!=null&&t.getBoundingClientRect))return{top:0,left:0};const e=t.getBoundingClientRect(),n=170,i=122,s=8,r=typeof window<"u"?window.innerWidth:1024,a=typeof window<"u"?window.innerHeight:768,d=Math.min(Math.max(s,e.right-n),r-n-s),c=e.bottom+4;return{top:c+i>a-s?Math.max(s,e.top-i-4):c,left:d}}toggleConversationMenu(t,e){if(this.activeMenuConversationId===t){this.activeMenuConversationId=null,this.activeMenuPosition=null,this.render();return}this.activeMenuConversationId=t,this.activeMenuPosition=this.getConversationMenuPosition(e),this.agentMenuOpen=!1,this.render()}toggleConversationDropdown(){this.conversationDropdownOpen=!this.conversationDropdownOpen,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render()}toggleArchivedConversations(){this.showArchivedConversations=!this.showArchivedConversations,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render()}toggleAgentMenu(){if(this.isLoading)return;const t=!!(this.activeMenuConversationId||this.conversationDropdownOpen);this.agentMenuOpen=!this.agentMenuOpen,this.activeMenuConversationId=null,this.conversationDropdownOpen=!1,(t||!this.syncAgentMenuDom())&&this.render()}normalizeAgentValue(t){var n;const e=String(t||"").trim();return this.config.agents.some(i=>i.value===e)?e:((n=this.config.agents[0])==null?void 0:n.value)||"mistral"}ensureConversationAgent(t,e=this._selectedAgent){return t?(t.selectedAgent=this.normalizeAgentValue(t.selectedAgent||e),t.selectedAgent):null}ensureConversationAgents(t=this._selectedAgent){this.conversations.forEach(e=>this.ensureConversationAgent(e,t))}selectAgent(t){if(this.isLoading||!t)return;const e=this.normalizeAgentValue(t);this._selectedAgent=e,this.activeConversation&&(this.activeConversation.selectedAgent=e,this.activeConversation.updatedAt=m()),this.payloadModelIsString()&&(this.selectedPromptEnrichments=[],this.composerPanelOpen=!1),this.agentMenuOpen=!1,this.persistState(),this.syncAgentSelectionDom()||this.render()}payloadModelIsString(){const t=String(this.selectedAgent||"").trim().toLowerCase();return["chatgpt","claude"].includes(t)}syncAgentSelectionDom(){var r,a,d;const t=this.shadowRoot;if(!t)return!1;const e=this.getSelectedAgent(),n=e.label||e.value,i=t.querySelector(".agentPickerButton"),s=i==null?void 0:i.querySelector("span");if(!i||!s)return!1;if(i.setAttribute("aria-label",`Modele ${n}`),i.setAttribute("aria-expanded","false"),i.setAttribute("data-tooltip",n),s.textContent=$(n),(r=t.querySelector(".agentPickerMenu"))==null||r.remove(),!this.canShowPromptEnrichmentMenu())(a=t.querySelector(".composerInsights"))==null||a.remove(),(d=t.querySelector(".composerToolButton"))==null||d.remove();else if(!t.querySelector(".composerToolButton")){const c=t.querySelector('[data-ref="input"]');if(!(c!=null&&c.parentElement))return!1;const p=document.createElement("button");p.className="composerToolButton",p.type="button",p.setAttribute("aria-label","Affiner la demande"),p.setAttribute("data-tooltip","Affiner"),p.setAttribute("data-tooltip-position","top"),p.setAttribute("data-action","toggle-composer-panel"),p.innerHTML=g("lightbulb"),p.addEventListener("mouseenter",()=>this.showTooltip(p)),p.addEventListener("mouseleave",()=>this.hideTooltip()),p.addEventListener("focus",()=>this.showTooltip(p)),p.addEventListener("blur",()=>this.hideTooltip()),p.addEventListener("click",h=>{h.stopPropagation(),this.hideTooltip(),this.toggleComposerPanel()}),c.parentElement.insertBefore(p,c)}return!0}syncAgentMenuDom(){var i;const t=this.shadowRoot,e=t==null?void 0:t.querySelector(".agentPicker"),n=e==null?void 0:e.querySelector(".agentPickerButton");if(!e||!n)return!1;if(n.setAttribute("aria-expanded",this.agentMenuOpen?"true":"false"),(i=e.querySelector(".agentPickerMenu"))==null||i.remove(),this.agentMenuOpen){if(typeof document>"u")return!1;const s=document.createElement("template");s.innerHTML=this.renderAgentPickerMenu(this.getSelectedAgent()).trim();const r=s.content.firstElementChild;if(!r)return!1;e.appendChild(r),this.bindAgentMenuEvents(r)}return!0}bindAgentMenuEvents(t){t.querySelectorAll("[data-tooltip]").forEach(e=>{e.addEventListener("mouseenter",()=>this.showTooltip(e)),e.addEventListener("mouseleave",()=>this.hideTooltip()),e.addEventListener("focus",()=>this.showTooltip(e)),e.addEventListener("blur",()=>this.hideTooltip()),e.addEventListener("click",()=>this.hideTooltip())}),t.querySelectorAll('[data-action="select-agent"]').forEach(e=>{e.addEventListener("click",n=>{n.stopPropagation(),this.selectAgent(e.getAttribute("data-agent"))})})}renderExportMenu(t){const e=typeof t=="object"?t:this.messages.find(r=>r.id===t),n=(e==null?void 0:e.id)||t,i=l(n);return`
      <div class="messageExportMenu" role="menu">
        ${Oe(J(e==null?void 0:e.content)).map(r=>`
          <button class="messageExportMenuButton" type="button" role="menuitem" data-action="export-message" data-format="csv" data-entity-type="${l(r.type)}" data-id="${i}">Export ${l(r.label)} CSV</button>
          <button class="messageExportMenuButton" type="button" role="menuitem" data-action="export-message" data-format="json" data-entity-type="${l(r.type)}" data-id="${i}">Export ${l(r.label)} JSON</button>
        `).join("")}
      </div>
    `}syncExportMenuDom(){const t=this.shadowRoot;if(!t)return!1;if(t.querySelectorAll('.messageExport [data-action="toggle-export-menu"]').forEach(s=>{s.setAttribute("aria-expanded",s.getAttribute("data-id")===this.activeExportMessageId?"true":"false")}),t.querySelectorAll(".messageExportMenu").forEach(s=>s.remove()),!this.activeExportMessageId)return!0;if(typeof document>"u")return!1;const e=[...t.querySelectorAll(".messageExport")].find(s=>s.getAttribute("data-message-id")===this.activeExportMessageId);if(!e)return!1;const n=document.createElement("template");n.innerHTML=this.renderExportMenu(this.activeExportMessageId).trim();const i=n.content.firstElementChild;return i?(e.appendChild(i),this.bindExportMenuEvents(i),!0):!1}bindExportMenuEvents(t){t.querySelectorAll('[data-action="export-message"]').forEach(e=>{e.addEventListener("click",n=>{n.stopPropagation(),this.exportMessage(e.getAttribute("data-id"),e.getAttribute("data-format"),e.getAttribute("data-entity-type"))})})}openRenameDialog(t){const e=this.conversations.find(n=>n.id===t);e&&(this.dialog={type:"rename",id:t,title:"Renommer la conversation",value:e.title},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openDeleteDialog(t){this.conversations.find(n=>n.id===t)&&(this.dialog={type:"delete",id:t,title:"Supprimer la conversation ?",text:"Cette action est irreversible."},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openArchiveDialog(t){this.conversations.find(n=>n.id===t&&!n.archivedAt)&&(this.dialog={type:"archive",id:t,title:"Archiver la conversation ?",text:"Elle sera masquee de la liste, sans etre supprimee."},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openClearDialog(){const t=this.activeConversation;!t||t.messages.length===0||(this.dialog={type:"clear",title:"Effacer la conversation ?",text:"Tous les messages de cette conversation seront supprimes."},this.render())}closeDialog(){this.dialog=null,this.render()}closeTransientOverlays(t){const e=typeof(t==null?void 0:t.composedPath)=="function"?t.composedPath():[],n=t==null?void 0:t.target,i=d=>e.some(c=>typeof(c==null?void 0:c.matches)=="function"&&c.matches(d)),s=d=>typeof(n==null?void 0:n.closest)=="function"&&n.closest(d),r=d=>i(d)||s(d);let a=!1;this.activeMenuConversationId&&!r(".conversationMenu")&&!r('[data-action="toggle-conversation-menu"]')&&(this.activeMenuConversationId=null,this.activeMenuPosition=null,a=!0),this.conversationDropdownOpen&&!r(".conversationDropdown")&&!r('[data-action="toggle-conversation-dropdown"]')&&(this.conversationDropdownOpen=!1,a=!0),this.agentMenuOpen&&!r(".agentPicker")&&!r('[data-action="toggle-agent-menu"]')&&(this.agentMenuOpen=!1,this.syncAgentMenuDom()||(a=!0)),this.composerPanelOpen&&!r(".composer")&&!r('[data-action="toggle-composer-panel"]')&&(this.composerPanelOpen=!1,a=!0),this.activeExportMessageId&&!r(".messageExport")&&!r('[data-action="toggle-export-menu"]')&&(this.activeExportMessageId=null,this.syncExportMenuDom()||(a=!0)),a&&(this.hideTooltip(),this.render())}confirmDialog(){var t,e;if(this.dialog){if(this.dialog.type==="rename"){const n=(t=this.shadowRoot)==null?void 0:t.querySelector('[data-ref="dialog-input"]'),i=(e=n==null?void 0:n.value)==null?void 0:e.trim();this.renameConversation(this.dialog.id,i)}this.dialog.type==="delete"&&this.deleteConversation(this.dialog.id),this.dialog.type==="archive"&&this.archiveConversation(this.dialog.id),this.dialog.type==="clear"&&this.clearConversation(),this.dialog=null,this.persistState(),this.render()}}deleteConversation(t){var e;this.conversations=this.conversations.filter(n=>n.id!==t),this.activeConversationId===t&&(this.activeConversationId=((e=this.visibleConversations[0])==null?void 0:e.id)||null),this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations})}renameConversation(t,e){const n=this.conversations.find(s=>s.id===t&&!s.archivedAt),i=String(e??"").trim();return!n||!i?null:(n.title=i,n.updatedAt=m(),this.persistState(),this.render(),this.emit("conversationchange",{conversation:n,conversations:this.conversations}),n)}archiveConversation(t){var n;const e=this.conversations.find(i=>i.id===t);return!e||e.archivedAt?null:(e.archivedAt=m(),e.updatedAt=m(),this.activeConversationId===t&&(this.activeConversationId=((n=this.visibleConversations[0])==null?void 0:n.id)||null),this.activeMenuConversationId=null,this.conversationDropdownOpen=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}),e)}restoreConversation(t){const e=this.conversations.find(n=>n.id===t);return!e||!e.archivedAt?null:(delete e.archivedAt,e.updatedAt=m(),this.activeConversationId=e.id,this.showArchivedConversations=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:e,conversations:this.conversations}),e)}clearConversation(){const t=this.activeConversation;!t||t.messages.length===0||(t.messages=[],t.updatedAt=m(),this.status="",this.persistState(),this.render(),this.emit("conversationclear",{conversation:t}))}clear(){return this.clearConversation(),this}destroy(){this.abort(),this.remove()}startEditingMessage(t){this.isLoading||!this.messages.find(n=>n.id===t&&n.type==="user")||(this.editingMessageId=t,this.render())}cancelEditingMessage(){this.editingMessageId=null,this.render()}async saveEditingMessage(t){var i;const e=[...((i=this.shadowRoot)==null?void 0:i.querySelectorAll('[data-ref="edit-input"]'))||[]].find(s=>s.getAttribute("data-id")===t),n=(e==null?void 0:e.value)??"";await this.editMessage(t,n)}async copyMessage(t){const e=this.messages.find(n=>n.id===t);if(e!=null&&e.content){try{await navigator.clipboard.writeText(e.content),this.status="Message copie",this.emit("copy",{message:e,conversation:this.activeConversation})}catch{this.status="Impossible de copier le message",this.emit("error",{error:new Error(this.status),conversation:this.activeConversation})}this.render()}}canExportMessage(t){return(t==null?void 0:t.type)==="assistant"&&!t.streaming&&!t.error&&!t.cancelled&&J(t.content).length>0}toggleExportMenu(t){this.activeExportMessageId=this.activeExportMessageId===t?null:t,this.syncExportMenuDom()||this.render()}exportMessage(t,e,n=""){const i=this.messages.find(f=>f.id===t),s=J(i==null?void 0:i.content),r=_e(s,n);if(!i||r.length===0)return;const a=e==="json"?"json":"csv",d=n&&S[n]?S[n]:wt(r),c=Ne(),p=`ialpha-${d.slug}-${i.id}-${c}.${a}`,h=a==="json"?JSON.stringify(r,null,2):`\uFEFF${Be(r)}`,u=a==="json"?"application/json;charset=utf-8":"text/csv;charset=utf-8";try{qe(p,h,u),this.activeExportMessageId=null,this.status=`Export ${d.label} ${a.toUpperCase()} prêt`,this.emit("export",{message:i,conversation:this.activeConversation,format:a,rows:r,entityType:n||null})}catch(f){this.status="Impossible d'exporter les données",this.emit("error",{error:f,conversation:this.activeConversation})}this.render()}async send(t){return this.submitPrompt(t,{appendUserMessage:!0})}async regenerateLastResponse(){const t=this.activeConversation;if(!t||this.isLoading)return null;const e=$t(t.messages,n=>n.type==="assistant");return e===-1?null:this.regenerateResponseFromMessage(t.messages[e].id)}async regenerateResponseFromMessage(t){const e=this.activeConversation;if(!e||this.isLoading)return null;const n=e.messages.findIndex(s=>s.id===t&&s.type==="assistant");if(n<=0)return null;const i=[...e.messages.slice(0,n)].reverse().find(s=>s.type==="user"&&s.content);return i?(e.messages.splice(n),e.updatedAt=m(),this.persistState(),this.render(),await this.submitPrompt(i.originalPrompt||i.content,{appendUserMessage:!1,sourceMessage:i,finalPrompt:i.finalPrompt,appliedEnrichments:i.appliedEnrichments||[]}),i):null}async editMessage(t,e,n={}){const i=this.activeConversation,s=String(e??"").trim();if(!i||this.isLoading||!s)return null;const r=i.messages.findIndex(c=>c.id===t&&c.type==="user");if(r===-1)return null;const a=i.messages[r];a.content=s,a.editedAt=m(),i.messages.splice(r+1);const d=i.messages.find(c=>c.type==="user");return(d==null?void 0:d.id)===a.id&&(i.title=At(s)),i.updatedAt=m(),this.editingMessageId=null,this.persistState(),this.render(),this.emit("messageedit",{message:a,conversation:i}),n.resend!==!1&&await this.submitPrompt(s,{appendUserMessage:!1,sourceMessage:a}),a}async retryMessage(t){const e=this.activeConversation;if(!e||this.isLoading)return;const n=e.messages.findIndex(s=>s.id===t);if(n<=0)return;const i=[...e.messages.slice(0,n)].reverse().find(s=>s.type==="user"&&s.content);i&&(e.messages.splice(n,1),e.updatedAt=m(),this.persistState(),this.render(),await this.submitPrompt(i.originalPrompt||i.content,{appendUserMessage:!1,sourceMessage:i,finalPrompt:i.finalPrompt,appliedEnrichments:i.appliedEnrichments||[]}))}findPromptForAssistant(t){const e=this.messages.findIndex(n=>n.id===t);return e<=0?null:[...this.messages.slice(0,e)].reverse().find(n=>n.type==="user"&&n.content)||null}modifyQuestionFromMessage(t){const e=this.findPromptForAssistant(t);e&&this.fillPrompt(e.originalPrompt||e.content)}async summarizeResponse(t){const e=this.messages.find(n=>n.id===t&&n.type==="assistant");!(e!=null&&e.content)||this.isLoading||await this.submitPrompt(`Resume ta reponse precedente de maniere courte et exploitable :
${e.content}`,{appendUserMessage:!0,trackStats:!1,preservePromptWhitespace:!0})}async deepenResponse(t){const e=this.messages.find(n=>n.id===t&&n.type==="assistant");!(e!=null&&e.content)||this.isLoading||await this.submitPrompt(`Approfondis la reponse precedente avec plus de details metier, sans inventer :
${e.content}`,{appendUserMessage:!0,trackStats:!1,preservePromptWhitespace:!0})}setMessageFeedback(t,e){const n=this.activeConversation,i=["positive","negative"].includes(e)?e:null;if(!n||!i)return null;const s=n.messages.find(r=>r.id===t&&r.type==="assistant");return!s||s.streaming?null:i==="negative"?(this.activeFeedbackMessageId=s.id,this.render(),s):(s.feedback=s.feedback===i?null:i,s.feedbackReason=null,this.activeFeedbackMessageId=null,s.feedback==="positive"&&this.recordFeedback(s,"positive"),n.updatedAt=m(),this.persistState(),this.render(),this.emit("feedback",{message:s,feedback:s.feedback,conversation:n}),s)}recordFeedback(t,e,n=null){const i=this.activeConversation;if(!i||!t)return;const s=this.findPromptForAssistant(t.id),r=(s==null?void 0:s.originalPrompt)||(s==null?void 0:s.content)||t.originalPrompt||"",a=R(r);if(a){const d=this.promptStats[a]||{count:0,lastUsedAt:m(),positiveFeedback:0,negativeFeedback:0};this.promptStats[a]={count:Number(d.count||0),lastUsedAt:d.lastUsedAt||m(),positiveFeedback:Number(d.positiveFeedback||0)+(e==="positive"?1:0),negativeFeedback:Number(d.negativeFeedback||0)+(e==="negative"?1:0)}}this.feedback.push({messageId:t.id,conversationId:i.id,prompt:r,normalizedPrompt:a,rating:e,reason:n,createdAt:m()})}setNegativeFeedbackReason(t,e){const n=this.activeConversation,i=this.messages.find(s=>s.id===t&&s.type==="assistant");return!n||!i||i.streaming?null:(i.feedback="negative",i.feedbackReason=e,this.activeFeedbackMessageId=null,this.recordFeedback(i,"negative",e),n.updatedAt=m(),this.persistState(),this.render(),this.emit("feedback",{message:i,feedback:i.feedback,reason:e,conversation:n}),i)}async submitPrompt(t,e={}){var f,k;this.activeConversationId||this.createConversation();const n=(f=this.shadowRoot)==null?void 0:f.querySelector('[data-ref="input"]'),i=(t??(n==null?void 0:n.value)??"").trim(),s=e.preservePromptWhitespace?i:St(i);if(!s||this.isLoading)return;const r=this.activeConversation;if(!r)return;n&&(n.value=""),this.composerValue="";const a=this.payloadModelIsString(),d=a?[]:Array.isArray(e.appliedEnrichments)?e.appliedEnrichments:[...this.selectedPromptEnrichments],c=e.finalPrompt||this.buildFinalPrompt(s,d),p=!a&&this.config.enableConversationContext?this.buildConversationContext(this.config.maxConversationContextTurns):[];this.composerPanelOpen=!1;let h=e.sourceMessage||[...r.messages].reverse().find(b=>b.type==="user"&&b.content===s);e.appendUserMessage!==!1?(r.messages.push({id:X("msg"),type:"user",content:s,originalPrompt:s,finalPrompt:c,appliedEnrichments:d,timestamp:m()}),h=r.messages[r.messages.length-1]):h&&(h.originalPrompt=h.originalPrompt||s,h.finalPrompt=c,h.appliedEnrichments=d),r.messages.filter(b=>b.type==="user").length===1&&(r.title=At(s));const u={id:X("msg"),type:"assistant",content:"",streaming:!0,phase:"thinking",timestamp:m(),startedAt:m(),originalPrompt:s,finalPrompt:c,appliedEnrichments:d};r.messages.push(u),r.updatedAt=m(),this.isLoading=!0,this.status="",this.selectedPromptEnrichments=[],this.abortController=new AbortController,this.persistState(),this.render(),this.startProcessingTimer(u),this.scrollToBottom(),e.appendUserMessage!==!1&&this.emit("message",{message:h,conversation:r});try{let b=0,D=0;const nt=d.map(C=>{var P;return(P=H.find(ot=>ot.id===C))==null?void 0:P.systemPromptEnrichmentID}).filter(C=>typeof C=="number"),it=s,q={model:this.selectedAgent,signal:this.abortController.signal,systemPromptEnrichmentIDs:a?void 0:nt,conversationContext:p.length>0?p:void 0,onDebug:C=>{u.debug=We(C)}};for await(const C of this.client().chat.stream(it,q)){if(Et(C)||Et(`${u.content}${C}`))throw Qe(`${u.content}${C}`);const P=Je(C);for(const ot of P){if((k=this.abortController)!=null&&k.signal.aborted)throw new DOMException("Aborted","AbortError");b+=1,u.phase="streaming",u.content+=ot,r.updatedAt=m();const It=Date.now();(b===1||P.length>1||It-D>60)&&(D=It,this.updateStreamingMessageContent(u)||this.render(),this.scrollToBottom()),P.length>1&&await Ge(14)}}u.content=yt(u.content),u.streaming=!1,u.phase="done",u.completedAt=m(),this.status="",this.emit("response",{message:u,conversation:r})}catch(b){u.streaming=!1,u.completedAt=m(),u.cancelled=(b==null?void 0:b.name)==="AbortError",u.phase=u.cancelled?"cancelled":"error",u.error=!u.cancelled,u.error&&(u.errorDetail=Ye(b)),u.content=u.cancelled?"Requete annulee.":Ze(b),this.status=u.cancelled?"Requete annulee":Xe(b),this.emit(u.cancelled?"abort":"error",{error:b,message:u,conversation:r})}finally{this.isLoading=!1,this.abortController=null,this.stopProcessingTimer(),e.trackStats!==!1&&this.updatePromptStats((h==null?void 0:h.originalPrompt)||s),r.updatedAt=m(),this.persistState(),this.render(),this.scrollToBottom()}}loadState(){var t,e,n;try{const i=localStorage.getItem(this.storageKey);if(!i)return;const s=JSON.parse(i);this.conversations=Array.isArray(s.conversations)?s.conversations:[],this.conversations.forEach(a=>{Array.isArray(a.messages)&&a.messages.forEach(d=>{d!=null&&d.streaming&&(d.streaming=!1,d.cancelled=!0,d.completedAt=d.completedAt||m(),d.content||(d.content="Requete interrompue."))})}),this.promptStats=s.promptStats&&typeof s.promptStats=="object"?s.promptStats:{},this.feedback=Array.isArray(s.feedback)?s.feedback:[],this.userPreferences={sendOnSuggestionClick:!1,...s.userPreferences&&typeof s.userPreferences=="object"?s.userPreferences:{}};const r=this.conversations.find(a=>a.id===s.activeConversationId&&!a.archivedAt);this.activeConversationId=(r==null?void 0:r.id)||((t=this.visibleConversations[0])==null?void 0:t.id)||null,this._selectedAgent=this.normalizeAgentValue(s.selectedAgent||((e=this.config.agents[0])==null?void 0:e.value)||"mistral"),this.ensureConversationAgents(this._selectedAgent),this.sidebarCollapsed=!!s.sidebarCollapsed,this.windowPosition=gt(s.windowPosition),this.config.persistWindowState&&!this.isEmbedded&&(this.persistedWindowState=mt(s.lastWindowState||s.windowState)||"normal")}catch{this.conversations=[],this.activeConversationId=null,this._selectedAgent=this.normalizeAgentValue(((n=this.config.agents[0])==null?void 0:n.value)||"mistral"),this.promptStats={},this.feedback=[],this.userPreferences={sendOnSuggestionClick:!1},this.windowPosition=null,this.persistedWindowState="normal"}}persistState(){try{localStorage.setItem(this.storageKey,JSON.stringify({version:2,conversations:this.conversations,activeConversationId:this.activeConversationId,selectedAgent:this._selectedAgent,windowState:this.windowState,lastWindowState:this.persistedWindowState,sidebarCollapsed:this.sidebarCollapsed,promptStats:this.promptStats,feedback:this.feedback,userPreferences:this.userPreferences,windowPosition:this.windowPosition}))}catch{}}scrollToBottom(){const t=typeof requestAnimationFrame=="function"?n=>requestAnimationFrame(()=>requestAnimationFrame(n)):n=>setTimeout(n,0),e=()=>{var i;const n=(i=this.shadowRoot)==null?void 0:i.querySelector('[data-ref="messages"]');n&&(n.scrollTop=n.scrollHeight)};t(e),typeof setTimeout=="function"&&setTimeout(e,50)}restoreConversationSearchFocus(t,e,n){(typeof requestAnimationFrame=="function"?requestAnimationFrame:s=>setTimeout(s,0))(()=>{var r;const s=(r=this.shadowRoot)==null?void 0:r.querySelector(`[data-action="search-conversations"][data-search-scope="${t}"]`);if(s&&(s.focus({preventScroll:!0}),typeof s.setSelectionRange=="function")){const a=s.value.length;s.setSelectionRange(e??a,n??a)}})}restoreComposerFocus(t,e){(typeof requestAnimationFrame=="function"?requestAnimationFrame:i=>setTimeout(i,0))(()=>{var s;const i=(s=this.shadowRoot)==null?void 0:s.querySelector('[data-ref="input"]');if(i&&(i.focus({preventScroll:!0}),typeof i.setSelectionRange=="function")){const r=i.value.length;i.setSelectionRange(t??r,e??r)}})}preventScrollChaining(t){(typeof t.composedPath=="function"?t.composedPath():[]).find(i=>{var s;return!(i instanceof Element)||!((s=this.shadowRoot)!=null&&s.contains(i))?!1:i.scrollHeight>i.clientHeight||i.scrollWidth>i.clientWidth})&&t.stopPropagation()}renderConversations(){const t=this.showArchivedConversations,e=this.searchConversations(this.conversationSearchQuery,{includeArchived:t}).filter(i=>t?i.archivedAt:!i.archivedAt);return(t?this.archivedConversations.length:this.visibleConversations.length)===0?`<div class="conversationMeta" style="padding: 10px;">${t?"Aucune conversation archivee":"Aucune conversation"}</div>`:e.length===0?'<div class="conversationMeta" style="padding: 10px;">Aucun resultat</div>':e.map(i=>`
      <div class="conversationRow ${i.id===this.activeConversationId?"conversationRow--active":""} ${t?"conversationRow--archived":""}" data-conversation-id="${l(i.id)}">
        <button class="conversationMain" type="button" data-action="${t?"restore-conversation":"select-conversation"}" data-id="${l(i.id)}">
          <span>
            <span class="conversationTitle" data-tooltip="${l(i.title)}">${l(i.title)}</span>
            <span class="conversationMeta">${t?"Arch.":l(Ct(i.updatedAt)||Fe(i.updatedAt))}</span>
          </span>
        </button>
        <span class="conversationActions">
          ${t?`<button class="iconButton iconButton--dark" type="button" aria-label="Restaurer" data-tooltip="Restaurer" data-tooltip-align="left" data-tooltip-position="bottom" data-action="restore-conversation" data-id="${l(i.id)}">${g("unarchive")}</button>`:`<button class="iconButton iconButton--dark" type="button" aria-label="Actions" data-tooltip="Actions" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-conversation-menu" data-id="${l(i.id)}">${g("dots")}</button>`}
        </span>
      </div>
    `).join("")}renderRecentPromptsMenu(){const t=this.getTopPromptStats(3);return t.length===0?"":`
      <div class="sidebarRecent">
        <button class="sidebarRecentToggle ${this.recentPromptsOpen?"sidebarRecentToggle--active":""}" type="button" data-action="toggle-recent-prompts" aria-expanded="${this.recentPromptsOpen?"true":"false"}" data-tooltip="Questions fréquentes">
          <span>Questions fréquentes</span>
          ${g(this.recentPromptsOpen?"chevronUp":"chevronDown")}
        </button>
        ${this.recentPromptsOpen?`
          <div class="sidebarRecentPanel">
            <div class="questionList">
              ${t.map(({prompt:e,stats:n})=>{const i=V(e),s=Ct(n==null?void 0:n.lastUsedAt);return`
                  <button class="questionRow" type="button" data-action="suggestion" data-prompt="${l(e)}" data-tooltip="${l(e)}">
                    <span class="questionTitle">${l(i)}</span>
                    <span class="questionMeta">${l(s)}</span>
                  </button>
                `}).join("")}
            </div>
          </div>
        `:""}
      </div>
    `}renderDynamicSuggestions(){const t=this.getDynamicSuggestions();return t.length===0?"":`
      <div class="insightBlock">
        <div class="insightHeader"><span>Suggestions</span><span>Modifier avant envoi</span></div>
        <div class="promptChipRow">
          ${t.map(e=>`
            <button class="promptChip" type="button" data-action="suggestion" data-prompt="${l(e)}" data-tooltip="${l(e)}">
              <span>${l(V(e))}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderPromptEnrichments(){return this.config.enablePromptEnrichment?`
      <div class="insightBlock">
        <div class="insightHeader"><span>Affiner la demande</span><span>Optionnel</span></div>
        <div class="promptChipRow">
          ${H.map(t=>`
              <button class="promptChip ${this.selectedPromptEnrichments.includes(t.id)?"promptChip--active":""}" type="button" data-action="toggle-enrichment" data-enrichment="${l(t.id)}">
                <span data-tooltip="${l(t.label)}">${l($(t.label))}</span>
              </button>
            `).join("")}
        </div>
      </div>
    `:""}renderComposerInsights(){if(!this.canShowPromptEnrichmentMenu()||!this.composerPanelOpen)return"";const t=this.renderPromptEnrichments();return t?`<div class="composerInsights">${t}</div>`:""}renderConversationDropdown(){return this.conversationDropdownOpen?`
      <div class="conversationDropdown">
        <div class="conversationDropdownHeader">
          <span class="conversationDropdownActions">
            <button class="iconButton iconButton--dark ${this.showArchivedConversations?"iconButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-archives">${g(this.showArchivedConversations?"message":"archive")}</button>
            <button class="iconButton iconButton--dark" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-align="left" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${g("plus")}</button>
          </span>
        </div>
        <div class="conversationSearch">
          <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="dropdown" value="${l(this.conversationSearchQuery)}" placeholder="Rechercher..." />
        </div>
        ${this.renderRecentPromptsMenu()}
        <div class="conversationSectionTitle">${this.showArchivedConversations?"Archives":"Conversations"}</div>
        <div class="conversationDropdownList">${this.renderConversations()}</div>
      </div>
    `:""}renderMobileConversationSelect(){return`
      <div class="mobileConversationBar">
        <select class="conversationSelect" data-action="mobile-select-conversation">
          ${this.visibleConversations.map(t=>`
            <option value="${l(t.id)}" ${t.id===this.activeConversationId?"selected":""}>${l(t.title)}</option>
          `).join("")}
        </select>
        <button class="iconButton iconButton--dark" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-align="left" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation?"":"disabled"}>${g("plus")}</button>
      </div>
    `}renderAssistantIcon(){const t=this.config;return t.assistantAvatarUrl&&T(t.assistantAvatarUrl)?`<img src="${l(t.assistantAvatarUrl)}" alt="" loading="lazy" />`:g(t.assistantIcon)}renderLauncher(){const t=this.config;return`
      <button class="launcher launcher--${t.launcherVariant==="button"?"button":"bubble"}" type="button" aria-label="Ouvrir le chatbot" data-action="open">
        ${this.renderAssistantIcon()}
        <span class="launcherLabel">${l(t.launcherLabel)}</span>
      </button>
    `}renderWelcome(){const t=this.config,e=t.suggestions;return`
      <div class="welcome">
        <div class="welcomeInner">
          <div class="welcomeIcon">${this.renderAssistantIcon()}</div>
          <h3 class="welcomeTitle">${l(t.welcomeTitle)}</h3>
          <p class="welcomeText">${l(t.welcomeText)}</p>
          <div class="suggestions">
            ${e.slice(0,Math.max(0,t.maxDynamicSuggestions||3)).map(n=>`
              <button class="suggestion" type="button" data-action="suggestion" data-prompt="${l(n)}" data-tooltip="${l(n)}">
                <span>${l(V(n,96))}</span>
              </button>
            `).join("")}
          </div>
        </div>
      </div>
    `}renderMessages(){return this.messages.length===0?this.renderWelcome():`
      <div class="messageList">
        ${this.messages.map(t=>this.renderMessage(t)).join("")}
      </div>
    `}getMessageReferences(t,e){return e.flatMap(n=>{const i=t==null?void 0:t[n];return i?Array.isArray(i)?i:[i]:[]})}renderReferenceItem(t,e){const n=typeof t=="string"?{title:t}:t||{},i=n.url||n.href||n.link,s=n.title||n.label||n.name||i||(e==="document"?"Document":"Source"),r=n.page?` p. ${n.page}`:n.type?` ${n.type}`:"",a=`${s}${r}`,d=`${g(e==="document"?"file":"external")}<span class="messageReferenceLabel" data-tooltip="${l(a)}">${l(a)}</span>`;return i&&T(i)?`<a class="messageReference" href="${l(i)}" target="_blank" rel="noopener noreferrer">${d}</a>`:`<span class="messageReference">${d}</span>`}renderMessageReferences(t){const e=this.getMessageReferences(t,["sources","citations"]),n=this.getMessageReferences(t,["documents","attachments"]),i=[...e.map(s=>this.renderReferenceItem(s,"source")),...n.map(s=>this.renderReferenceItem(s,"document"))];return i.length?`<div class="messageReferences">${i.join("")}</div>`:""}renderThinkingState(t){if(!t.streaming||t.content)return"";const e=Z(t)||"0s",n=t.thinkingBody||t.reasoning||"";return`
      <div class="messageThinking" role="status" aria-live="polite">
        <div class="messageThinkingLabel" data-ref="thinking-timer" data-message-id="${l(t.id)}">Traitement en cours depuis ${l(e)}</div>
        <div class="messageThinkingDivider" aria-hidden="true"></div>
        ${n?`<div class="messageThinkingBody">${l(n)}</div>`:""}
        <div class="messageThinkingState" data-ref="thinking-state" data-message-id="${l(t.id)}">${l(this.getThinkingPhrase(0))}</div>
      </div>
    `}renderWorkSummary(t){if(t.streaming||!t.completedAt||!t.startedAt)return"";const e=Z(t);return e?`
      <div class="messageWorkSummary">
        <div class="messageWorkSummaryLabel">
          <span>A travaill&eacute; pendant ${l(e)}</span>
          <span class="messageWorkSummaryChevron" aria-hidden="true">&rsaquo;</span>
        </div>
        <div class="messageWorkSummaryDivider" aria-hidden="true"></div>
      </div>
    `:""}renderFeedbackPanel(t){return this.activeFeedbackMessageId!==t.id?"":`
      <div class="feedbackPanel">
        <div class="feedbackPanelTitle">Pourquoi cette réponse ne convient pas ?</div>
        <div class="feedbackReasonList">
          ${pe.map(e=>`
            <button class="promptChip" type="button" data-action="feedback-reason" data-id="${l(t.id)}" data-reason="${l(e)}">
              <span>${l(e)}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderOutOfScopeSuggestions(t){return!this.config.enableOutOfScopeSuggestions||t.streaming||!Ke(t.content)?"":`
      <div class="outOfScopePanel">
        <div class="outOfScopeTitle">Question hors périmètre détectée. Essayez plutôt :</div>
        <div class="promptChipRow">
          ${he.map(e=>`
            <button class="promptChip" type="button" data-action="suggestion" data-prompt="${l(e.prompt)}" data-tooltip="${l(e.prompt)}">
              <span>${l($(e.label))}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderDebugDetails(t){if(!this.config.debug)return"";const e=t.debug||(t.errorDetail?{executionError:t.errorDetail}:null);if(!e)return"";const n=Array.isArray(e.tables)?e.tables:[],i=n.length?n.map(r=>`${r.name}${r.score?` (${r.score.toFixed(2)})`:""}${r.keywordMatch?" [keyword]":""}`).join(`
`):"",s=Ve(e.timings);return`
      <details class="errorDetails">
        <summary>Detail technique</summary>
        <div class="debugGrid">
          ${e.originalPrompt?`<div class="debugItem"><span class="debugItemLabel">Question originale</span><span class="debugItemValue">${l(e.originalPrompt)}</span></div>`:""}
          ${e.resolvedPrompt?`<div class="debugItem"><span class="debugItemLabel">Question utilisee</span><span class="debugItemValue">${l(e.resolvedPrompt)}</span></div>`:""}
          <div class="debugItem"><span class="debugItemLabel">Contexte</span><span class="debugItemValue">${e.usesContext?"utilise":"non utilise"}${e.contextConfidence?` (${Math.round(e.contextConfidence*100)}%)`:""}${e.contextReason?` - ${l(e.contextReason)}`:""}</span></div>
          ${i?`<div class="debugItem"><span class="debugItemLabel">Tables</span><pre class="debugCode">${l(i)}</pre></div>`:""}
          ${e.sql?`<div class="debugItem"><span class="debugItemLabel">SQL</span><pre class="debugCode">${l(e.sql)}</pre></div>`:""}
          ${s?`<div class="debugItem"><span class="debugItemLabel">Timings</span><pre class="debugCode">${l(s)}</pre></div>`:""}
          ${e.model?`<div class="debugItem"><span class="debugItemLabel">Modele</span><span class="debugItemValue">${l(e.model)} - ${Number(e.inputTokens||0)} in / ${Number(e.outputTokens||0)} out - $${Number(e.costUsd||0).toFixed(6)}</span></div>`:""}
          ${e.executionError?`<div class="debugItem"><span class="debugItemLabel">Erreur execution</span><pre class="debugCode">${l(e.executionError)}</pre></div>`:""}
        </div>
      </details>
    `}renderMessage(t){var a;const e=t.type==="assistant"?Y(t.content,this.config):l(t.content),n=t.type!=="assistant"||!t.streaming||!!t.content,i=$t(this.messages,d=>d.type==="assistant"),s=i!==-1&&((a=this.messages[i])==null?void 0:a.id)===t.id,r=this.canExportMessage(t);return t.type==="user"?this.editingMessageId===t.id?`
          <div class="messageRow messageRow--user messageRow--editing">
            <div class="messageUser">
              <div class="messageEdit">
                <textarea class="messageEditTextarea" data-ref="edit-input" data-id="${l(t.id)}">${l(t.content)}</textarea>
                <div class="messageEditActions">
                  <button class="dialogButton" type="button" data-action="cancel-edit-message">Annuler</button>
                  <button class="dialogButton dialogButton--primary" type="button" data-action="save-edit-message" data-id="${l(t.id)}">Relancer</button>
                </div>
              </div>
            </div>
          </div>
        `:`
        <div class="messageRow messageRow--user">
          <div class="messageUser">
            <div class="messageBubble messageBubble--user"><div class="messageContent">${e}</div></div>
            <span class="messageTime">${l(kt(t.timestamp))}</span>
            ${t.editedAt?'<span class="messageEdited">Requête modifiée</span>':""}
            <div class="messageActions">
              <button class="iconButton iconButton--dark" type="button" aria-label="Modifier" data-tooltip="Modifier" data-tooltip-align="left" data-action="edit-message" data-id="${l(t.id)}">${g("edit")}</button>
            </div>
          </div>
        </div>
      `:`
      <div class="messageRow messageRow--assistant ${t.streaming?"messageRow--streaming":""}" data-message-id="${l(t.id)}">
        <div class="messageAssistant">
          <div class="messageAssistantHeader">
            <div class="messageAvatar">${this.renderAssistantIcon()}</div>
            <span class="messageLabel">${l(this.config.title)}</span>
            <span class="messageTime">${l(kt(t.timestamp))}</span>
          </div>
          <div class="messageAssistantBody">
            ${this.renderThinkingState(t)}
            ${this.config.showWorkSummary?this.renderWorkSummary(t):""}
            ${n?`<div class="messageBubble messageBubble--assistant ${t.error?"messageBubble--error":""}"><div class="messageContent" data-ref="assistant-content" data-message-id="${l(t.id)}">${e}</div></div>`:""}
            ${this.renderOutOfScopeSuggestions(t)}
            ${this.renderDebugDetails(t)}
            ${this.renderMessageReferences(t)}
            <div class="messageActions">
              ${t.streaming?"":`<button class="iconButton iconButton--dark" type="button" aria-label="Copier" data-tooltip="Copier" data-action="copy-message" data-id="${l(t.id)}">${g("copy")}</button>`}
              ${r?`
                <span class="messageExport" data-message-id="${l(t.id)}">
                  <button class="iconButton iconButton--dark" type="button" aria-label="Exporter" aria-haspopup="menu" aria-expanded="${this.activeExportMessageId===t.id?"true":"false"}" data-tooltip="Exporter" data-action="toggle-export-menu" data-id="${l(t.id)}">${g("export")}</button>
                  ${this.activeExportMessageId===t.id?this.renderExportMenu(t):""}
                </span>
              `:""}
              ${!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="${s?"Regenerer la reponse":"Regenerer depuis ce message"}" data-tooltip="${s?"Regenerer":"Regenerer depuis ici"}" data-action="regenerate-response" data-id="${l(t.id)}">${g("retry")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Modifier la question" data-tooltip="Modifier la question" data-action="modify-question" data-id="${l(t.id)}">${g("edit")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Resumer" data-tooltip="Resumer" data-action="summarize-response" data-id="${l(t.id)}">${g("message")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Approfondir" data-tooltip="Approfondir" data-action="deepen-response" data-id="${l(t.id)}">${g("spark")}</button>`:""}
              ${t.error||t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Relancer cette reponse" data-tooltip="Relancer" data-action="retry-message" data-id="${l(t.id)}">${g("retry")}</button>`:""}
              ${t.streaming?"":`<button class="iconButton iconButton--dark ${t.feedback==="positive"?"iconButton--active":""}" type="button" aria-label="Marquer comme utile" data-tooltip="Utile" data-action="message-feedback" data-feedback="positive" data-id="${l(t.id)}">${g("thumbsUp")}</button>`}
              ${t.streaming?"":`<button class="iconButton iconButton--dark ${t.feedback==="negative"?"iconButton--active":""}" type="button" aria-label="Marquer comme pas utile" data-tooltip="Pas utile" data-action="message-feedback" data-feedback="negative" data-id="${l(t.id)}">${g("thumbsDown")}</button>`}
            </div>
            ${this.renderFeedbackPanel(t)}
          </div>
        </div>
      </div>
    `}getSelectedAgent(){const t=this.config.agents;return t.find(e=>e.value===this.selectedAgent)||t[0]||{value:"mistral",label:"Mistral"}}renderAgentPicker(){const t=this.getSelectedAgent(),e=t.label||t.value;return`
      <div class="agentPicker">
        <button class="agentPickerButton" type="button" aria-label="Modele ${l(e)}" aria-haspopup="menu" aria-expanded="${this.agentMenuOpen?"true":"false"}" data-action="toggle-agent-menu" data-tooltip="${l(e)}" ${this.isLoading?"disabled":""}>
          <span>${l($(e))}</span>
          ${g("chevronDown")}
        </button>
        ${this.agentMenuOpen?this.renderAgentPickerMenu(t):""}
      </div>
    `}renderAgentPickerMenu(t=this.getSelectedAgent()){return`
      <div class="agentPickerMenu" role="menu" aria-label="Choisir un modele">
        ${this.config.agents.map(e=>{const n=e.value===t.value,i=e.label||e.value;return`
            <button class="agentPickerOption ${n?"agentPickerOption--active":""}" type="button" role="menuitemradio" aria-checked="${n?"true":"false"}" data-action="select-agent" data-agent="${l(e.value)}" data-tooltip="${l(i)}">
              <span>${l($(i))}</span>
              ${n?g("check"):""}
            </button>
          `}).join("")}
      </div>
    `}renderWindow(){var r,a;const t=this.config,e=this.windowState==="fullscreen",n=this.windowState==="normal",i=e&&this.sidebarCollapsed,s=this.canShowPromptEnrichmentMenu();return`
      <section class="window ${e?"window--fullscreen":""} ${n?"window--compact":""} ${i?"window--sidebarCollapsed":""}" aria-label="${l(t.title)}">
        <aside class="sidebar">
          ${e?`
            <div class="sidebarHeader sidebarHeader--fullscreen">
              <div class="sidebarToolbar">
                <div class="sidebarToolbarActions">
                  <button class="sidebarToolbarButton" type="button" aria-label="Replier la liste" data-tooltip="Replier" data-tooltip-position="bottom" data-action="toggle-sidebar">${g("sidebar")}</button>
                  <button class="sidebarToolbarButton ${this.showArchivedConversations?"sidebarToolbarButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-position="bottom" data-action="toggle-archives">${g(this.showArchivedConversations?"message":"archive")}</button>
                  <button class="sidebarToolbarButton" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${g("edit")}</button>
                </div>
              </div>
              <div class="conversationSearch conversationSearch--fullscreen">
                <label class="conversationSearchFrame">
                  ${g("search")}
                  <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="sidebar" value="${l(this.conversationSearchQuery)}" placeholder="Rechercher" />
                </label>
              </div>
            </div>
          `:`
            <div class="sidebarHeader">
              <button class="newConversation" type="button" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${g("plus")}<span>Nouvelle conversation</span></button>
              <button class="iconButton iconButton--dark ${this.showArchivedConversations?"iconButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-archives">${g(this.showArchivedConversations?"message":"archive")}</button>
            </div>
            <div class="conversationSearch">
              <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="sidebar" value="${l(this.conversationSearchQuery)}" placeholder="Rechercher..." />
            </div>
          `}
          ${this.renderRecentPromptsMenu()}

          <div class="questionSectionTitle">Conversations</div>
          <div class="conversationList">${this.renderConversations()}</div>
        </aside>
        <div class="shell">
          <header class="header">
            ${e?`
              <div class="brand">
                ${i?`<button class="iconButton iconButton--dark sidebarRestoreButton" type="button" aria-label="Afficher la liste des conversations" data-tooltip="Conversations" data-tooltip-position="bottom" data-action="toggle-sidebar">${g("sidebar")}</button>`:""}
                <div class="brandIcon">${this.renderAssistantIcon()}</div>
                <div>
                  <div class="headerTitle" data-tooltip="${l(t.title)}">${l(t.title)}</div>
                  <div class="headerSubtitle" data-tooltip="${l(t.subtitle)}">${l(t.subtitle)}</div>
                </div>
              </div>
            `:`
              <button class="conversationSelector" type="button" data-action="toggle-conversation-dropdown">
                <span class="conversationSelectorTitle" data-tooltip="${l(((r=this.activeConversation)==null?void 0:r.title)||"Nouvelle conversation")}">${l(((a=this.activeConversation)==null?void 0:a.title)||"Nouvelle conversation")}</span>
                ${g("chevronDown")}
              </button>
              ${this.renderConversationDropdown()}
            `}
            <div class="headerActions">
              ${this.isEmbedded?"":`<button class="iconButton" type="button" aria-label="${e?"Reduire":"Plein ecran"}" data-tooltip="${e?"Reduire":"Plein ecran"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-fullscreen">${g(e?"normal":"fullscreen")}</button>`}
              ${this.isEmbedded?"":`<button class="iconButton" type="button" aria-label="Fermer" data-tooltip="Fermer" data-tooltip-align="left" data-tooltip-position="bottom" data-action="close">${g("close")}</button>`}
            </div>
          </header>
          <main class="messages" data-ref="messages">${this.renderMessages()}</main>
          ${this.status&&!this.isLoading?`<div class="status">${l(this.status)}</div>`:""}
          <form class="composer" data-action="send-form">
            ${this.renderComposerInsights()}
            <div class="inputRow">
              ${this.renderAgentPicker()}
              <span class="inputDivider" aria-hidden="true"></span>
              ${s?`<button class="composerToolButton ${this.composerPanelOpen||this.selectedPromptEnrichments.length?"composerToolButton--active":""}" type="button" aria-label="Affiner la demande" data-tooltip="Affiner" data-tooltip-position="top" data-action="toggle-composer-panel" ${this.isLoading?"disabled":""}>${g("lightbulb")}</button>`:""}
              <textarea class="textarea" rows="1" data-ref="input" ${this.isLoading?"disabled":""} placeholder="${l(t.placeholder)}">${l(this.composerValue)}</textarea>
              ${this.isLoading?`<button class="send send--stop" type="button" aria-label="Arreter la generation" data-tooltip="Arreter" data-action="abort">${g("stop")}</button>`:`<button class="send" type="submit" aria-label="Envoyer">${g("send")}</button>`}
            </div>
          </form>
        </div>
      </section>
    `}renderDialog(){if(!this.dialog)return"";if(this.dialog.type==="rename")return`
        <div class="dialogOverlay" data-action="close-dialog">
          <section class="dialog" role="dialog" aria-modal="true" aria-label="${l(this.dialog.title)}" data-dialog>
            <div class="dialogHeader">${l(this.dialog.title)}</div>
            <div class="dialogBody">
              <input class="dialogInput" data-ref="dialog-input" value="${l(this.dialog.value)}" />
            </div>
            <div class="dialogActions">
              <button class="dialogButton" type="button" data-action="close-dialog">Annuler</button>
              <button class="dialogButton dialogButton--primary" type="button" data-action="confirm-dialog">Enregistrer</button>
            </div>
          </section>
        </div>
      `;const t=this.dialog.type==="delete",e=this.dialog.type==="delete"?"Supprimer":this.dialog.type==="archive"?"Archiver":"Effacer";return`
      <div class="dialogOverlay" data-action="close-dialog">
        <section class="dialog" role="dialog" aria-modal="true" aria-label="${l(this.dialog.title)}" data-dialog>
          <div class="dialogHeader">${l(this.dialog.title)}</div>
          <div class="dialogBody">${l(this.dialog.text)}</div>
          <div class="dialogActions">
            <button class="dialogButton" type="button" data-action="close-dialog">Annuler</button>
            <button class="dialogButton ${t?"dialogButton--danger":"dialogButton--primary"}" type="button" data-action="confirm-dialog">${e}</button>
          </div>
        </section>
      </div>
    `}renderConversationMenu(){const t=this.conversations.find(n=>n.id===this.activeMenuConversationId&&!n.archivedAt);if(!t)return"";const e=this.activeMenuPosition||{top:0,left:0};return`
      <div class="conversationMenu" style="top: ${Math.round(e.top)}px; left: ${Math.round(e.left)}px;">
        <button class="conversationMenuButton" type="button" data-action="rename-conversation" data-id="${l(t.id)}">${g("edit")}<span>Renommer</span></button>
        <button class="conversationMenuButton" type="button" data-action="archive-conversation" data-id="${l(t.id)}">${g("archive")}<span>Archiver</span></button>
        <button class="conversationMenuButton conversationMenuButton--danger" type="button" data-action="delete-conversation" data-id="${l(t.id)}">${g("trash")}<span>Supprimer</span></button>
      </div>
    `}showTooltip(t){var q;const e=(q=t==null?void 0:t.getAttribute)==null?void 0:q.call(t,"data-tooltip");if(!e||!this.shadowRoot)return;this.hideTooltip();const n=this.shadowRoot.querySelector(".root");if(!n)return;const i=document.createElement("div");i.className="tooltipOverlay",i.textContent=e,i.setAttribute("role","tooltip"),n.appendChild(i);const s=t.getBoundingClientRect(),r=n.getBoundingClientRect(),a=i.getBoundingClientRect(),d=8,c=8,p=Math.max(r.width,a.width+d*2),h=Math.max(r.height,a.height+d*2),u=s.left-r.left+s.width/2,f=Math.min(Math.max(d,u-a.width/2),p-a.width-d),k=s.top-r.top,b=s.bottom-r.top,D=k-a.height-c<d,nt=D?Math.min(b+c,h-a.height-d):Math.max(d,k-a.height-c),it=Math.min(Math.max(10,u-f),a.width-10);i.classList.add(D?"tooltipOverlay--bottom":"tooltipOverlay--top"),i.style.left=`${Math.round(f)}px`,i.style.top=`${Math.round(nt)}px`,i.style.setProperty("--tooltip-arrow-left",`${Math.round(it)}px`)}hideTooltip(){var t;(t=this.shadowRoot)==null||t.querySelectorAll(".tooltipOverlay").forEach(e=>e.remove())}render(){if(!this.shadowRoot)return;const t=this.config,e=this.isEmbedded,n=!e&&t.launcherPlacement==="inline",i=!e&&t.launcherPlacement==="external";this.shadowRoot.innerHTML=`
      <style>${Zt}</style>
      <div class="root ${e?"root--embedded":""} ${n?"root--inline":""} ${i?"root--external":""} ${this.windowState==="fullscreen"?"root--fullscreen":""} ${this.windowState==="hidden"&&!e?"":"root--open"}" style="--ialpha-primary: ${l(t.primaryColor)}; --ialpha-secondary: ${l(t.secondaryColor)}; ${this.getRootPositionStyle()}">
        ${this.windowState==="hidden"&&!e?i?"":this.renderLauncher():this.renderWindow()}
      </div>
      ${this.renderDialog()}
      ${this.renderConversationMenu()}
    `,this.bindEvents()}bindEvents(){var n,i,s,r;const t=this.shadowRoot;if(!t)return;t.querySelectorAll("[data-tooltip]").forEach(a=>{a.addEventListener("mouseenter",()=>this.showTooltip(a)),a.addEventListener("mouseleave",()=>this.hideTooltip()),a.addEventListener("focus",()=>this.showTooltip(a)),a.addEventListener("blur",()=>this.hideTooltip()),a.addEventListener("click",()=>this.hideTooltip())}),t.querySelectorAll("[data-action]").forEach(a=>{a.addEventListener("click",d=>{if(this.suppressNextClick){this.suppressNextClick=!1,d.preventDefault(),d.stopPropagation();return}const c=a.getAttribute("data-action");c==="open"&&this.open(),c==="close"&&this.close(),c==="minimize"&&this.minimize(),c==="toggle-fullscreen"&&this.toggleFullscreen(),c==="toggle-sidebar"&&this.toggleSidebar(),c==="toggle-agent-menu"&&(d.stopPropagation(),this.toggleAgentMenu()),c==="select-agent"&&(d.stopPropagation(),this.selectAgent(a.getAttribute("data-agent"))),c==="new-conversation"&&this.createConversation(),c==="select-conversation"&&this.selectConversation(a.getAttribute("data-id")),c==="toggle-conversation-menu"&&(d.stopPropagation(),this.toggleConversationMenu(a.getAttribute("data-id"),a)),c==="toggle-conversation-dropdown"&&(d.stopPropagation(),this.toggleConversationDropdown()),c==="toggle-archives"&&(d.stopPropagation(),this.toggleArchivedConversations()),c==="rename-conversation"&&(d.stopPropagation(),this.openRenameDialog(a.getAttribute("data-id"))),c==="delete-conversation"&&(d.stopPropagation(),this.openDeleteDialog(a.getAttribute("data-id"))),c==="archive-conversation"&&(d.stopPropagation(),this.openArchiveDialog(a.getAttribute("data-id"))),c==="restore-conversation"&&(d.stopPropagation(),this.restoreConversation(a.getAttribute("data-id"))),c==="clear-conversation"&&this.openClearDialog(),c==="abort"&&this.abort(),c==="suggestion"&&this.handleSuggestion(a.getAttribute("data-prompt")),c==="toggle-recent-prompts"&&(d.stopPropagation(),this.toggleRecentPrompts()),c==="toggle-composer-panel"&&(d.stopPropagation(),this.toggleComposerPanel()),c==="toggle-enrichment"&&(d.stopPropagation(),this.togglePromptEnrichment(a.getAttribute("data-enrichment"))),c==="copy-message"&&this.copyMessage(a.getAttribute("data-id")),c==="toggle-export-menu"&&(d.stopPropagation(),this.toggleExportMenu(a.getAttribute("data-id"))),c==="export-message"&&(d.stopPropagation(),this.exportMessage(a.getAttribute("data-id"),a.getAttribute("data-format"),a.getAttribute("data-entity-type"))),c==="retry-message"&&this.retryMessage(a.getAttribute("data-id")),c==="regenerate-last-response"&&this.regenerateLastResponse(),c==="regenerate-response"&&this.regenerateResponseFromMessage(a.getAttribute("data-id")),c==="modify-question"&&this.modifyQuestionFromMessage(a.getAttribute("data-id")),c==="summarize-response"&&this.summarizeResponse(a.getAttribute("data-id")),c==="deepen-response"&&this.deepenResponse(a.getAttribute("data-id")),c==="message-feedback"&&this.setMessageFeedback(a.getAttribute("data-id"),a.getAttribute("data-feedback")),c==="feedback-reason"&&(d.stopPropagation(),this.setNegativeFeedbackReason(a.getAttribute("data-id"),a.getAttribute("data-reason"))),c==="edit-message"&&this.startEditingMessage(a.getAttribute("data-id")),c==="cancel-edit-message"&&this.cancelEditingMessage(),c==="save-edit-message"&&this.saveEditingMessage(a.getAttribute("data-id")),c==="close-dialog"&&this.closeDialog(),c==="confirm-dialog"&&(d.stopPropagation(),this.confirmDialog())})}),(n=t.querySelector(".header"))==null||n.addEventListener("pointerdown",a=>this.startWindowDrag(a)),t.querySelectorAll("[data-dialog]").forEach(a=>{a.addEventListener("click",d=>d.stopPropagation())}),t.addEventListener("click",a=>this.closeTransientOverlays(a)),t.addEventListener("wheel",a=>this.preventScrollChaining(a),{capture:!0,passive:!0}),(i=t.querySelector('[data-ref="dialog-input"]'))==null||i.addEventListener("keydown",a=>{a.key==="Enter"&&this.confirmDialog(),a.key==="Escape"&&(this.closeDialog(),this.closeTransientOverlays(a))}),(s=t.querySelector('[data-action="send-form"]'))==null||s.addEventListener("submit",a=>{a.preventDefault(),this.send()});const e=t.querySelector('[data-ref="input"]');e==null||e.addEventListener("keydown",a=>{a.key==="Enter"&&!a.shiftKey&&(a.preventDefault(),this.send())}),e==null||e.addEventListener("input",a=>{const d=this.composerValue.trim().length===0,c=a.target.value,p=c.trim().length===0,h=a.target.selectionStart,u=a.target.selectionEnd;this.composerValue=c,p&&(this.selectedPromptEnrichments=[],this.composerPanelOpen=!1),d!==p&&(this.render(),this.restoreComposerFocus(h,u))}),t.querySelectorAll('[data-action="search-conversations"]').forEach(a=>{a.addEventListener("input",d=>{const c=a.getAttribute("data-search-scope"),p=d.target.selectionStart,h=d.target.selectionEnd;this.conversationSearchQuery=d.target.value,this.render(),this.restoreConversationSearchFocus(c,p,h)})}),(r=t.querySelector('[data-action="mobile-select-conversation"]'))==null||r.addEventListener("change",a=>{this.selectConversation(a.target.value)})}}function et(o=U){return typeof customElements>"u"?tt:(customElements.get(o)||customElements.define(o,tt),customElements.get(o))}function tn(o,t={}){et(t.tagName||U);const e=typeof o=="string"?document.querySelector(o):o;if(!e)throw new Error("IAlphaChatbot.mount target not found.");const n=document.createElement(t.tagName||U);return Object.entries({baseUrl:"base-url",token:"token",apiKey:"api-key",title:"title",subtitle:"subtitle",placeholder:"placeholder",launcherLabel:"launcher-label",launcherVariant:"launcher-variant",launcherPlacement:"launcher-placement",assistantIcon:"assistant-icon",assistantAvatarUrl:"assistant-avatar-url",welcomeTitle:"welcome-title",welcomeText:"welcome-text",storageKey:"storage-key",primaryColor:"primary-color",secondaryColor:"secondary-color",debug:"debug",enableDynamicSuggestions:"enable-dynamic-suggestions",sendOnSuggestionClick:"send-on-suggestion-click",maxDynamicSuggestions:"max-dynamic-suggestions",enableConversationContext:"enable-conversation-context",maxConversationContextTurns:"max-conversation-context-turns",enablePromptEnrichment:"enable-prompt-enrichment",showFrequentInSidebar:"show-frequent-in-sidebar",showComposerInsights:"show-composer-insights",enableOutOfScopeSuggestions:"enable-out-of-scope-suggestions",showWorkSummary:"show-work-summary",showAdvancedResponseActions:"show-advanced-response-actions",enableEntityLinks:"enable-entity-links",entityLinkTarget:"entity-link-target",persistWindowState:"persist-window-state",mode:"mode",thinkingPhrases:"thinking-phrases"}).forEach(([s,r])=>{t[s]!==void 0&&n.setAttribute(r,t[s])}),t.suggestions&&n.setAttribute("suggestions",JSON.stringify(t.suggestions)),t.agents&&n.setAttribute("agents",JSON.stringify(t.agents)),t.defaultPromptConstraints&&n.setAttribute("default-prompt-constraints",JSON.stringify(t.defaultPromptConstraints)),t.embedded&&n.setAttribute("embedded",""),t.callbacks&&(n.callbacks=t.callbacks),(t.entityLinks!==void 0||t.enableEntityLinks!==void 0||t.entityLinkTarget!==void 0)&&(n.runtimeConfig={...n.runtimeConfig||{},...t.entityLinks!==void 0?{entityLinks:I(t.entityLinks)}:{},...t.enableEntityLinks!==void 0?{enableEntityLinks:t.enableEntityLinks!==!1}:{},...t.entityLinkTarget!==void 0?{entityLinkTarget:t.entityLinkTarget==="_blank"?"_blank":"_self"}:{}}),Object.entries(t).forEach(([s,r])=>{/^on[A-Z]/.test(s)&&typeof r=="function"&&(n.callbacks={...n.callbacks||{},[s]:r})}),e.appendChild(n),n}typeof window<"u"&&window.customElements&&et();class Pt extends ht{constructor(){super(),this._isLoading=!1,this._abortController=null,this.attachShadow({mode:"open"})}static get observedAttributes(){return["placeholder","disabled"]}get isLoading(){return this._isLoading}set isLoading(t){this._isLoading=!!t,this._updateButton()}connectedCallback(){this._render()}attributeChangedCallback(){this.shadowRoot.innerHTML&&this._render()}abort(){var t;(t=this._abortController)==null||t.abort()}_render(){var i;const t=this.getAttribute("placeholder")??"Ecrivez votre message...",e=((i=this.shadowRoot.querySelector('[data-ref="input"]'))==null?void 0:i.value)??"";this.shadowRoot.innerHTML=`
      <style>${Xt}</style>
      <form class="composer" data-action="send-form">
        <div class="inputRow">
          <textarea class="textarea" rows="1" part="textarea" placeholder="${l(t)}" data-ref="input" ${this.hasAttribute("disabled")?"disabled":""}></textarea>
          ${this._isLoading?`<button class="send send--stop" type="button" aria-label="Arrêter la génération" data-ref="btn" data-action="abort">${pt}</button>`:`<button class="send" type="submit" aria-label="Envoyer" data-ref="btn">${ct}</button>`}
        </div>
      </form>
    `;const n=this.shadowRoot.querySelector('[data-ref="input"]');e&&(n.value=e,this._autoResize(n)),this._setupListeners()}_updateButton(){const t=this.shadowRoot.querySelector('[data-ref="btn"]');t&&(this._isLoading?(t.className="send send--stop",t.type="button",t.setAttribute("aria-label","Arrêter la génération"),t.setAttribute("data-action","abort"),t.innerHTML=pt):(t.className="send",t.type="submit",t.setAttribute("aria-label","Envoyer"),t.removeAttribute("data-action"),t.innerHTML=ct))}_setupListeners(){const t=this.shadowRoot.querySelector(".composer"),e=this.shadowRoot.querySelector('[data-ref="input"]');!t||!e||(t.addEventListener("submit",n=>{n.preventDefault(),this._submit()}),e.addEventListener("keydown",n=>{n.key==="Enter"&&!n.shiftKey&&(n.preventDefault(),this._submit())}),e.addEventListener("input",()=>this._autoResize(e)),t.addEventListener("click",n=>{var i;n.target.closest('[data-action="abort"]')&&((i=this._abortController)==null||i.abort(),this.dispatchEvent(new CustomEvent("abort",{bubbles:!0,composed:!0})))}))}_autoResize(t){t.style.height="auto",t.style.height=`${Math.min(t.scrollHeight,130)}px`}_submit(){const t=this.shadowRoot.querySelector('[data-ref="input"]'),e=((t==null?void 0:t.value)??"").trim();!e||this._isLoading||(t.value="",this._autoResize(t),this._abortController=new AbortController,this.dispatchEvent(new CustomEvent("send",{detail:{prompt:e,signal:this._abortController.signal},bubbles:!0,composed:!0})))}}function Tt(o=ye){return typeof customElements>"u"?Pt:(customElements.get(o)||customElements.define(o,Pt),customElements.get(o))}return typeof window<"u"&&window.customElements&&Tt(),v.IAlphaChatbotElement=tt,v.IAlphaClient=dt,v.defineIAlphaChatbot=et,v.defineIAlphaInput=Tt,v.mount=tn,v.renderAssistantContent=Y,v.renderMarkdown=ze,Object.defineProperty(v,Symbol.toStringTag,{value:"Module"}),v})({});
