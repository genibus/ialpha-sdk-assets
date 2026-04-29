var IAlphaChatbot=(function(f){"use strict";var we=Object.defineProperty;var xe=(f,b,S)=>b in f?we(f,b,{enumerable:!0,configurable:!0,writable:!0,value:S}):f[b]=S;var C=(f,b,S)=>xe(f,typeof b!="symbol"?b+"":b,S);class b extends Error{constructor(t){super(t),this.name=new.target.name}}class S extends b{}class I extends b{constructor(e,i){super(e);C(this,"cause");this.cause=i}}class ft extends I{}class E extends b{constructor(e,i,n){super(e);C(this,"status");C(this,"body");this.status=i,this.body=n}}class bt extends E{}class vt extends E{}const wt="https://localhost:5001",xt=3e4;class yt{constructor(t={}){C(this,"baseUrl");C(this,"fetchImpl");C(this,"timeoutMs");C(this,"headers");var e;if(this.baseUrl=Ct(t.baseUrl??wt),this.fetchImpl=t.fetch??((e=globalThis.fetch)==null?void 0:e.bind(globalThis)),this.timeoutMs=t.timeoutMs??xt,this.headers={...t.headers??{}},t.token&&(this.headers.Authorization=`Bearer ${t.token}`),t.apiKey&&(this.headers["x-api-key"]=t.apiKey),!this.fetchImpl)throw new Error("No fetch implementation found. Use Node.js 18+ or pass options.fetch.")}async postText(t,e,i={}){return(await this.request(t,e,i)).text()}async postStream(t,e,i={}){const n=await this.request(t,e,i);if(!n.body)throw new I("The API response did not include a readable stream.");return n.body}async request(t,e,i){const n=new AbortController,s=i.timeoutMs??this.timeoutMs;let r=!1;const a=setTimeout(()=>{r=!0,n.abort()},s),c=At(n.signal,i.signal);try{const l=await this.fetchImpl(new URL(t,this.baseUrl),{method:"POST",headers:{"content-type":"application/json",accept:"application/json, text/plain, text/event-stream",...this.headers},body:JSON.stringify(e),signal:c});return l.ok||await kt(l),l}catch(l){throw St(l)?r?new ft(`Request timed out after ${s}ms.`,l):l:l instanceof E?l:new I("Network request failed.",l)}finally{clearTimeout(a)}}}async function kt(o){const t=await o.text().catch(()=>{}),e=`iAlpha API error ${o.status}${t?`: ${t}`:""}`;throw o.status===401||o.status===403?new bt(e,o.status,t):o.status===429?new vt(e,o.status,t):new E(e,o.status,t)}function Ct(o){return o.endsWith("/")?o:`${o}/`}function At(o,t){if(!t)return o;const e=new AbortController,i=()=>e.abort();return o.aborted||t.aborted?e.abort():(o.addEventListener("abort",i,{once:!0}),t.addEventListener("abort",i,{once:!0})),e.signal}function St(o){return o instanceof DOMException&&o.name==="AbortError"}const Mt="/api/Chat/AskMistral",Pt="/api/Chat/AskMistralStream",$t="/api/Chat/AskChatGPT",Et="/api/Chat/AskChatGPTStream";class Tt{constructor(t){C(this,"http");this.http=t}ask(t,e){return Q(e==null?void 0:e.model)==="chatgpt"?this.askChatGPT(t,e):this.askMistral(t,e)}async askMistral(t,e){return T(t),this.http.postText(Mt,J(t,e),e)}async askChatGPT(t,e){return T(t),this.http.postText($t,t,e)}stream(t,e){return Q(e==null?void 0:e.model)==="chatgpt"?this.streamChatGPT(t,e):this.streamMistral(t,e)}async*streamMistral(t,e){T(t),yield*this.streamWithPath(Pt,J(t,e),e)}async*streamChatGPT(t,e){T(t),yield*this.streamWithPath(Et,t,e)}async*streamWithPath(t,e,i){const s=(await this.http.postStream(t,e,i)).getReader(),r=new TextDecoder;let a="";try{for(;;){const{value:c,done:l}=await s.read();if(l)break;a=X(a+r.decode(c,{stream:!0})),yield*Y(a,p=>{a=p})}a=X(a+r.decode()),yield*Y(a,()=>{a=""})}finally{s.releaseLock()}}}function Q(o){return String(o??"mistral").trim().toLowerCase()==="chatgpt"?"chatgpt":"mistral"}function T(o){if(typeof o!="string"||o.trim().length===0)throw new S("prompt must be a non-empty string.")}function J(o,t){return{userPrompt:o,systemPromptEnrichmentIDs:Array.isArray(t==null?void 0:t.systemPromptEnrichmentIDs)?t.systemPromptEnrichmentIDs:[]}}function*Y(o,t){let e=0;for(;;){const i=o.indexOf(`

`,e);if(i===-1){t(o.slice(e));return}const n=o.slice(e,i);e=i+2;const s=n.split(`
`).filter(c=>c.startsWith("data:")).map(c=>c.startsWith("data: ")?c.slice(6):c.slice(5));if(s.length===0)continue;const r=s.join(`
`);if(r==="[DONE]"){t("");return}const a=Lt(r);a.length>0&&(yield a)}}function X(o){return o.replace(/\r\n/g,`
`).replace(/\r/g,`
`)}function Lt(o){const t=o.trim();if(!t)return o;try{const e=JSON.parse(t);return Rt(e)}catch{return o}}function Rt(o){if(typeof o=="string")return o;if(typeof o=="number"||typeof o=="boolean")return String(o);if(!o||typeof o!="object")return"";const t=o;for(const i of["content","token","delta","text","message","answer","response"])if(typeof t[i]=="string")return t[i];const e=t.choices;if(Array.isArray(e)&&e.length>0){const i=e[0];if(typeof i.text=="string")return i.text;if(i.delta&&typeof i.delta=="object"){const n=i.delta;if(typeof n.content=="string")return n.content}if(i.message&&typeof i.message=="object"){const n=i.message;if(typeof n.content=="string")return n.content}}return""}class Z{constructor(t={}){C(this,"chat");const e=new yt(t);this.chat=new Tt(e)}}const It="https://localhost:5001/api",Bt="ialpha-chatbot",Dt="Assistant iAlpha",Ot="Assistant conversationnel",zt="Ecrivez votre message...",qt="Assistant",Ft="Comment puis-je vous aider ?",_t="Posez-moi vos questions.",Ht=["Quelle est la duree moyenne des locations en 2025 ?","Combien d'appartements sont disponibles ?","Quel est le numéro de téléphone du contact du bien 1111 ?"],Nt=[{value:"mistral",label:"Mistral",stream:!0},{value:"chatgpt",label:"ChatGPT",stream:!0}],jt=["Si la donnee est indisponible, le dire clairement.","Ne pas inventer de resultat."],B=[{id:"district",systemPromptEnrichmentID:0,label:"Par arrondissement",constraint:"Si possible, preciser par arrondissement."},{id:"propertyType",systemPromptEnrichmentID:1,label:"Par type de bien",constraint:"Si possible, preciser par type de bien."},{id:"period",systemPromptEnrichmentID:2,label:"Sur une periode",constraint:"Si une periode est pertinente, la preciser clairement."},{id:"short",systemPromptEnrichmentID:3,label:"Reponse courte",constraint:"Repondre de maniere courte et directement exploitable."},{id:"detailed",systemPromptEnrichmentID:4,label:"Reponse detaillee",constraint:"Donner une reponse detaillee avec les points metier importants."},{id:"numbersOnly",systemPromptEnrichmentID:5,label:"Chiffres si possible",constraint:"Inclure les chiffres uniquement si la donnee est disponible."}],Wt=["Reponse incorrecte","Trop vague","Hors sujet","Manque de donnees","Trop longue"],Ut=[{label:"Questions sur les logements",prompt:"Combien de logements sont disponibles actuellement ?"},{label:"Questions sur les contacts",prompt:"Quels contacts sont lies a ce logement ?"},{label:"Questions sur les locations",prompt:"Quelle est la duree moyenne des locations ?"},{label:"Questions sur la facturation",prompt:"Quel est le panier moyen facture ?"}],Vt={conversationchange:"onConversationChange",conversationclear:"onConversationClear"},D="ialpha-chatbot",tt=typeof HTMLElement>"u"?class{}:HTMLElement,Gt=`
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
    min-height: 170px;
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
`;function O(o,t){if(!o)return t;try{const e=JSON.parse(o);return Array.isArray(e)?e:t}catch{return t}}function y(o,t=!0){if(o==null)return t;if(o===""||o===!0)return!0;if(o===!1)return!1;const e=String(o).trim().toLowerCase();return["false","0","no","off"].includes(e)?!1:["true","1","yes","on"].includes(e)?!0:t}function Kt(o,t){const e=Number.parseInt(o,10);return Number.isFinite(e)&&e>0?e:t}function Qt(o){try{return typeof localStorage>"u"?null:localStorage.getItem(o)}catch{return null}}function v(o){return typeof structuredClone=="function"?structuredClone(o):JSON.parse(JSON.stringify(o))}function et(o){if(!o||typeof o!="object")return null;const t=Number(o.left),e=Number(o.top);return!Number.isFinite(t)||!Number.isFinite(e)?null:{left:t,top:e}}function it(o){return["normal","fullscreen"].includes(o)?o:null}function z(o,t,e,i){const n=typeof window<"u"?window.innerWidth:1024,s=typeof window<"u"?window.innerHeight:768,r=8;return{left:Math.round(Math.min(Math.max(r,o),Math.max(r,n-e-r))),top:Math.round(Math.min(Math.max(r,t),Math.max(r,s-i-r)))}}function Jt(o="floating"){const t=typeof window<"u"?window.innerWidth:1024,e=typeof window<"u"?window.innerHeight:768,i=t<=760?12:24,n=t<=760?Math.max(300,t-24):420,s=o==="external"?Math.min(680,e-96):Math.min(600,e-150),r=o==="external"?72:e-s-(t<=760?80:100);return z(t-n-i,r,n,s)}function d(o){return String(o??"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#039;")}function M(o,t=34){const e=String(o??"").replace(/\s+/g," ").trim();return e.length<=t?e:`${e.slice(0,Math.max(0,t-1)).trimEnd()}…`}function Yt(o){const t=String(o??"").replace(/\s+/g," ").trim();return t?`${t.charAt(0).toLocaleUpperCase("fr-FR")}${t.slice(1)}`:""}function q(o,t=34){return M(Yt(o),t)}function F(o){try{const t=typeof window<"u"?window.location.href:"https://localhost/",e=new URL(o,t);return["http:","https:","mailto:","tel:"].includes(e.protocol)}catch{return!1}}const Xt={contactid:"contactID",contact:"contactID",rentalid:"rentalID",rental:"rentalID",location:"rentalID",companyid:"companyID",company:"companyID",entreprise:"companyID",accommodationid:"accommodationID",accommodation:"accommodationID",bien:"accommodationID",logement:"accommodationID"},Zt=/\b(contactID|contact|rentalID|rental|location|companyID|company|entreprise|accommodationID|accommodation|bien|logement)\s*(?:(?:#|:)?\s*(\d+)|\((\d+)\))/gi;function te(o){return Xt[String(o??"").toLowerCase()]||null}function L(o){return!o||typeof o!="object"?{}:Object.fromEntries(Object.entries(o).filter(([,t])=>typeof t=="function"||typeof t=="string"))}function ee(o,t,e){const i=o==null?void 0:o[t];return typeof i=="function"?i(e,t):typeof i=="string"?i.replaceAll(":id",e).replaceAll("{id}",e):""}function ie(o,t){return`${String(o??"").trim()} #${t}`}function ne(o,t={}){const e=nt(o);if(t.enableEntityLinks===!1)return d(e);const i=L(t.entityLinks);if(Object.keys(i).length===0)return d(e);let n="",s=0;for(const r of e.matchAll(Zt)){const[a,c,l,p]=r,h=l||p,k=r.index??0,w=te(c),m=w?ee(i,w,h):"";if(!w||!m||!F(m))continue;n+=d(e.slice(s,k));const A=t.entityLinkTarget==="_blank"?"_blank":"_self",P=A==="_blank"?' rel="noopener noreferrer"':"";n+=`<a class="entityLink entityLink--${d(w)}" href="${d(m)}" target="${A}"${P} data-entity-type="${d(w)}" data-entity-id="${d(h)}">${d(ie(c,h))}</a>`,s=k+a.length}return n+=d(e.slice(s)),n}function nt(o){return ot(o).replace(/\r\n/g,`
`).replace(/([^\n])\s*(?=Bien\s+#\d+\s+[—-])/g,`$1
`).replace(/\*\*([^*\n]+)\*\*/g,"$1").replace(/__([^_\n]+)__/g,"$1").replace(/(^|[^*])\*([^*\n]+)\*/g,"$1$2").replace(/(^|[^_])_([^_\n]+)_/g,"$1$2").replace(/^\n/,"")}function oe(o){return d(nt(o))}function _(o,t={}){return ne(o,t)}function ot(o){return String(o??"").replace(/\b(en|de|des|du|au|aux|sur|pour|avant|apres|après|depuis)(?=\d{4}\b)/gi,"$1 ").replace(/(\d)(?=(?:logements?|locations?|biens?|contacts?|appartements?|maisons?|dossiers?|contrats?|factures?|requ[eê]tes?)\b)/gi,"$1 ")}function u(o){const t={chat:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a4 4 0 0 1-4 4H8l-5 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/></svg>',send:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 2 11 13"/><path d="m22 2-7 20-4-9-9-4z"/></svg>',close:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M18 6 6 18M6 6l12 12"/></svg>',minimize:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M5 12h14"/></svg>',fullscreen:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M8 3H5a2 2 0 0 0-2 2v3"/><path d="M21 8V5a2 2 0 0 0-2-2h-3"/><path d="M3 16v3a2 2 0 0 0 2 2h3"/><path d="M16 21h3a2 2 0 0 0 2-2v-3"/></svg>',normal:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 3v4a2 2 0 0 1-2 2H3"/><path d="M15 3v4a2 2 0 0 0 2 2h4"/><path d="M9 21v-4a2 2 0 0 0-2-2H3"/><path d="M15 21v-4a2 2 0 0 1 2-2h4"/></svg>',plus:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M12 5v14M5 12h14"/></svg>',dots:'<svg viewBox="0 0 24 24" fill="currentColor"><circle cx="12" cy="5" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="12" cy="19" r="1.8"/></svg>',chevronDown:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m6 9 6 6 6-6"/></svg>',chevronUp:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m18 15-6-6-6 6"/></svg>',check:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>',search:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>',sidebar:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><rect x="3.5" y="3.5" width="17" height="17" rx="3"/><path d="M9 4v16"/><path d="M6.2 8h.01"/><path d="M6.2 12h.01"/></svg>',message:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a4 4 0 0 1-4 4H7l-4 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/></svg>',robot:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="5" y="8" width="14" height="11" rx="3"/><path d="M12 8V4"/><path d="M9 4h6"/><path d="M8.5 13h.01"/><path d="M15.5 13h.01"/><path d="M10 16h4"/></svg>',lightbulb:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 14c.2-1 .7-1.7 1.4-2.5A4.8 4.8 0 1 0 8 8.3c0 1.2.4 2.3 1.3 3.2.7.8 1.2 1.5 1.4 2.5"/><path d="M9 18h6"/><path d="M10 22h4"/></svg>',copy:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',trash:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v5M14 11v5"/></svg>',archive:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 8v13H3V8"/><path d="M1 3h22v5H1z"/><path d="M10 12h4"/></svg>',unarchive:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 8v13H3V8"/><path d="M1 3h22v5H1z"/><path d="m9 14 3-3 3 3"/><path d="M12 11v7"/></svg>',edit:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z"/></svg>',spark:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l1.8 5.2L19 10l-5.2 1.8L12 17l-1.8-5.2L5 10l5.2-1.8Z"/><path d="M19 15l.8 2.2L22 18l-2.2.8L19 21l-.8-2.2L16 18l2.2-.8Z"/></svg>',retry:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 12a9 9 0 1 0 3-6.7"/><path d="M3 3v6h6"/></svg>',thumbsUp:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M7 10v12"/><path d="M15 5.9 14 10h5.8a2 2 0 0 1 2 2.3l-1.3 7a2 2 0 0 1-2 1.7H7"/><path d="M7 10H3v12h4"/><path d="M14 10V4a2 2 0 0 0-2-2l-5 8"/></svg>',thumbsDown:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17 14V2"/><path d="M9 18.1 10 14H4.2a2 2 0 0 1-2-2.3l1.3-7A2 2 0 0 1 5.5 3H17"/><path d="M17 14h4V2h-4"/><path d="M10 14v6a2 2 0 0 0 2 2l5-8"/></svg>',external:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 3h6v6"/><path d="M10 14 21 3"/><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/></svg>',file:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/></svg>',stop:'<svg viewBox="0 0 24 24" fill="currentColor"><rect x="7" y="7" width="10" height="10" rx="2"/></svg>'};return t[o]||t.chat}function g(){return new Date().toISOString()}function se(o){if(!o)return"";try{return new Intl.DateTimeFormat("fr-FR",{day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit"}).format(new Date(o))}catch{return""}}function st(o){if(!o)return"";try{return new Intl.DateTimeFormat("fr-FR",{hour:"2-digit",minute:"2-digit"}).format(new Date(o))}catch{return""}}function at(o){if(!o)return"";const t=new Date(o).getTime();if(!Number.isFinite(t))return"";const e=Math.max(0,Math.floor((Date.now()-t)/1e3));if(e<60)return"maint.";const i=Math.floor(e/60);if(i<60)return`${i} min`;const n=Math.floor(i/60);if(n<24)return`${n} h`;const s=Math.floor(n/24);if(s<30)return`${s} j`;const r=Math.floor(s/30);return r<12?`${r} mois`:`${Math.floor(r/12)} an`}function ae(o){const t=Math.max(0,Math.floor(Number(o||0)/1e3)),e=Math.floor(t/60),i=t%60;return e>0?`${e}m ${i}s`:`${i}s`}function H(o){if(!(o!=null&&o.startedAt))return"";const t=new Date(o.startedAt).getTime(),e=o.completedAt?new Date(o.completedAt).getTime():Date.now();return!Number.isFinite(t)||!Number.isFinite(e)||e<t?"":ae(e-t)}function N(o){return`${o}-${Date.now()}-${Math.random().toString(36).slice(2,9)}`}function rt(o){const t=o.trim().replace(/\s+/g," ");return t.length<=42?t:`${t.slice(0,39)}...`}function re(o){return de(String(o??"").trim().replace(/\s+/g," "))}function de(o){return String(o??"").replace(/\b(en|de|des|du|au|aux|sur|pour|avant|apres|après|depuis)(?=\d{4}\b)/gi,"$1 ").replace(/(\d)(?=(?:logements?|locations?|biens?|contacts?|appartements?|maisons?|dossiers?|contrats?|factures?|requ[eê]tes?|deals?|baux)\b)/gi,"$1 ").replace(/([a-zà-ÿ])(?=\d{4}\b)/gi,"$1 ").replace(/([?!.,;:])(?=\S)/g,"$1 ").replace(/\s+/g," ").trim()}function R(o){return String(o??"").trim().toLowerCase().replace(/\s+/g," ").replace(/[.!?,;:]+$/g,"").trim()}function j(o){const t=R(o);return t.startsWith("resume ta reponse precedente")||t.startsWith("résume ta réponse précédente")||t.startsWith("approfondis la reponse precedente")||t.startsWith("approfondis la réponse précédente")}function dt(o){const t=new Set,e=[];return o.forEach(i=>{const n=String(i??"").trim(),s=R(n);!n||t.has(s)||(t.add(s),e.push(n))}),e}function le(o){const t=String(o??"").toLowerCase();return/je ne suis pas en mesure|je suis specialise|je suis spécialisé|hors perimetre|hors périmètre|je ne peux pas repondre|je ne peux pas répondre/.test(t)}function lt(o){const t=String(o??"");return/^iAlpha API error \d{3}/i.test(t)||/Microsoft\.[\w.]+Exception/i.test(t)||/--- End of stack trace/i.test(t)||/\bat\s+[\w.<>`]+\(/.test(t)||/HEADERS\s*====/i.test(t)}function ce(o){const t=new Error("Technical backend error.");return t.detail=String(o??""),t.isTechnicalPayload=!0,t}function pe(o){const t=String(o??"");return t.length<=48?[t]:t.match(/\S+\s*/g)||[t]}function he(o){return new Promise(t=>setTimeout(t,o))}function ue(o){var t;return(o==null?void 0:o.detail)||(o==null?void 0:o.body)||((t=o==null?void 0:o.cause)==null?void 0:t.message)||(o==null?void 0:o.stack)||(o==null?void 0:o.message)||String(o||"Erreur inconnue")}function ge(o){const t=o==null?void 0:o.status;return t===401||t===403?"Votre session a expire. Reconnectez-vous puis relancez la demande.":t===429?"Trop de demandes ont ete envoyees. Reessayez dans quelques instants.":t>=500||o!=null&&o.isTechnicalPayload?"Le service a rencontre une erreur interne. Vous pouvez relancer la demande.":(o==null?void 0:o.name)==="NetworkError"?"Impossible de joindre le service pour le moment.":(o==null?void 0:o.name)==="TimeoutError"?"La demande a pris trop de temps. Vous pouvez reessayer.":"Desole, une erreur s'est produite. Vous pouvez reessayer."}function me(o){const t=o==null?void 0:o.status;return t>=500||o!=null&&o.isTechnicalPayload?"Erreur du service":t===401||t===403?"Session expiree":t===429?"Limite atteinte":(o==null?void 0:o.name)==="TimeoutError"?"Delai depasse":(o==null?void 0:o.name)==="NetworkError"?"Service indisponible":"Erreur"}function ct(o,t){for(let e=o.length-1;e>=0;e-=1)if(t(o[e],e))return e;return-1}class W extends tt{static get observedAttributes(){return["base-url","token","api-key","title","chat-title","subtitle","placeholder","launcher-label","launcher-variant","launcher-placement","assistant-icon","assistant-avatar-url","welcome-title","welcome-text","storage-key","primary-color","secondary-color","suggestions","agents","debug","enable-dynamic-suggestions","send-on-suggestion-click","max-dynamic-suggestions","enable-prompt-enrichment","default-prompt-constraints","enable-out-of-scope-suggestions","show-frequent-in-sidebar","show-composer-insights","show-work-summary","show-advanced-response-actions","enable-entity-links","entity-link-target","persist-window-state","mode","embedded"]}constructor(){super(),this.attachShadow&&this.attachShadow({mode:"open"}),this.windowState="hidden",this.conversations=[],this.activeConversationId=null,this.selectedAgent="mistral",this.isLoading=!1,this.status="",this.abortController=null,this.activeMenuConversationId=null,this.activeMenuPosition=null,this.conversationDropdownOpen=!1,this.agentMenuOpen=!1,this.activeFeedbackMessageId=null,this.composerPanelOpen=!1,this.composerValue="",this.dialog=null,this.callbacks={},this.conversationSearchQuery="",this.editingMessageId=null,this.promptStats={},this.feedback=[],this.userPreferences={sendOnSuggestionClick:!1},this.selectedPromptEnrichments=[],this.showArchivedConversations=!1,this.recentPromptsOpen=!1,this.sidebarCollapsed=!1,this.processingTimer=null,this.titleOverride=null,this.windowPosition=null,this.persistedWindowState="normal",this.runtimeConfig={},this.dragState=null,this.suppressNextClick=!1,this.suppressClickHandler=null,this.suppressClickTimer=null,this.dragMoveHandler=null,this.dragEndHandler=null}connectedCallback(){this.absorbNativeTitleAttribute(),this.isEmbedded&&this.windowState==="hidden"&&(this.windowState="normal"),this.loadState(),this.render()}disconnectedCallback(){this.abort(),this.stopProcessingTimer(),this.stopWindowDrag(),this.clearSuppressedClick()}attributeChangedCallback(t,e,i){t==="title"&&i!==null&&e!==i&&this.absorbNativeTitleAttribute(),this.isConnected&&this.render()}absorbNativeTitleAttribute(){if(typeof this.getAttribute!="function")return;const t=this.getAttribute("title");t!==null&&(this.titleOverride=t,this.removeAttribute("title"))}get config(){const t=n=>typeof this.getAttribute=="function"?this.getAttribute(n):null,e=n=>typeof this.hasAttribute=="function"?this.hasAttribute(n):!1,i=this.runtimeConfig||{};return{baseUrl:t("base-url")||It,token:t("token")||Qt("token")||void 0,apiKey:t("api-key")||void 0,title:t("chat-title")||this.titleOverride||Dt,subtitle:t("subtitle")||Ot,placeholder:t("placeholder")||zt,launcherLabel:t("launcher-label")||qt,launcherVariant:t("launcher-variant")||"bubble",launcherPlacement:t("launcher-placement")||"floating",assistantIcon:t("assistant-icon")||"chat",assistantAvatarUrl:t("assistant-avatar-url")||void 0,welcomeTitle:t("welcome-title")||Ft,welcomeText:t("welcome-text")||_t,storageKey:t("storage-key")||Bt,primaryColor:t("primary-color")||"#ee8a6a",secondaryColor:t("secondary-color")||"#0cb9c5",suggestions:O(t("suggestions"),Ht),agents:O(t("agents"),Nt),debug:e("debug")&&t("debug")!=="false",enableDynamicSuggestions:y(t("enable-dynamic-suggestions"),!0),sendOnSuggestionClick:y(t("send-on-suggestion-click"),this.userPreferences.sendOnSuggestionClick===!0),maxDynamicSuggestions:Kt(t("max-dynamic-suggestions"),3),enablePromptEnrichment:y(t("enable-prompt-enrichment"),!0),defaultPromptConstraints:O(t("default-prompt-constraints"),jt),enableOutOfScopeSuggestions:y(t("enable-out-of-scope-suggestions"),!0),showFrequentInSidebar:y(t("show-frequent-in-sidebar"),!1),showComposerInsights:y(t("show-composer-insights"),!1),showWorkSummary:y(t("show-work-summary"),!1),showAdvancedResponseActions:y(t("show-advanced-response-actions"),!1),enableEntityLinks:i.enableEntityLinks!==void 0?i.enableEntityLinks!==!1:y(t("enable-entity-links"),!0),entityLinks:L(i.entityLinks),entityLinkTarget:i.entityLinkTarget||t("entity-link-target")||"_self",persistWindowState:y(t("persist-window-state"),!1),mode:e("embedded")?"embedded":t("mode")||"floating"}}get isEmbedded(){return this.config.mode==="embedded"}get storageKey(){return`${this.config.storageKey}:state`}get activeConversation(){return this.conversations.find(t=>t.id===this.activeConversationId)||null}get messages(){var t;return((t=this.activeConversation)==null?void 0:t.messages)||[]}get visibleConversations(){return this.conversations.filter(t=>!t.archivedAt)}get archivedConversations(){return this.conversations.filter(t=>t.archivedAt)}get canCreateConversation(){const t=this.activeConversation;return this.scrollToBottom(),!t||t.messages.length>0}getState(){return{conversations:v(this.conversations),activeConversationId:this.activeConversationId,selectedAgent:this.selectedAgent,windowState:this.windowState,lastWindowState:this.persistedWindowState,sidebarCollapsed:this.sidebarCollapsed,promptStats:v(this.promptStats),feedback:v(this.feedback),userPreferences:v(this.userPreferences),windowPosition:this.windowPosition?{...this.windowPosition}:null}}setState(t={}){return Array.isArray(t.conversations)&&(this.conversations=v(t.conversations)),t.activeConversationId!==void 0&&(this.activeConversationId=t.activeConversationId),t.selectedAgent!==void 0&&(this.selectedAgent=t.selectedAgent),t.windowState!==void 0&&!this.isEmbedded&&(this.windowState=t.windowState),t.lastWindowState!==void 0&&!this.isEmbedded&&(this.persistedWindowState=it(t.lastWindowState)||this.persistedWindowState),t.sidebarCollapsed!==void 0&&(this.sidebarCollapsed=!!t.sidebarCollapsed),t.promptStats&&typeof t.promptStats=="object"&&(this.promptStats=v(t.promptStats)),Array.isArray(t.feedback)&&(this.feedback=v(t.feedback)),t.userPreferences&&typeof t.userPreferences=="object"&&(this.userPreferences={...this.userPreferences,...v(t.userPreferences)}),t.windowPosition!==void 0&&!this.isEmbedded&&(this.windowPosition=et(t.windowPosition)),this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}),this}getConversations(){return v(this.conversations)}getActiveConversation(){return this.activeConversation?v(this.activeConversation):null}searchConversations(t="",e={}){const i=t.trim().toLowerCase(),n=e.includeArchived===!0;return this.conversations.filter(s=>n||!s.archivedAt).filter(s=>{if(!i)return!0;const r=s.title||"",a=Array.isArray(s.messages)?s.messages.map(c=>c.content||"").join(" "):"";return`${r} ${a}`.toLowerCase().includes(i)}).map(s=>v(s))}setToken(t){t?this.setAttribute("token",t):this.removeAttribute("token")}setConfig(t={}){return Object.entries({baseUrl:"base-url",token:"token",apiKey:"api-key",title:"chat-title",subtitle:"subtitle",placeholder:"placeholder",launcherLabel:"launcher-label",launcherVariant:"launcher-variant",launcherPlacement:"launcher-placement",assistantIcon:"assistant-icon",assistantAvatarUrl:"assistant-avatar-url",welcomeTitle:"welcome-title",welcomeText:"welcome-text",storageKey:"storage-key",primaryColor:"primary-color",secondaryColor:"secondary-color",debug:"debug",enableDynamicSuggestions:"enable-dynamic-suggestions",sendOnSuggestionClick:"send-on-suggestion-click",maxDynamicSuggestions:"max-dynamic-suggestions",enablePromptEnrichment:"enable-prompt-enrichment",showFrequentInSidebar:"show-frequent-in-sidebar",showComposerInsights:"show-composer-insights",enableOutOfScopeSuggestions:"enable-out-of-scope-suggestions",showWorkSummary:"show-work-summary",showAdvancedResponseActions:"show-advanced-response-actions",enableEntityLinks:"enable-entity-links",entityLinkTarget:"entity-link-target",persistWindowState:"persist-window-state",mode:"mode"}).forEach(([i,n])=>{t[i]!==void 0&&this.setAttribute(n,t[i])}),t.suggestions&&this.setAttribute("suggestions",JSON.stringify(t.suggestions)),t.agents&&this.setAttribute("agents",JSON.stringify(t.agents)),t.defaultPromptConstraints&&this.setAttribute("default-prompt-constraints",JSON.stringify(t.defaultPromptConstraints)),t.embedded!==void 0&&(t.embedded?this.setAttribute("embedded",""):this.removeAttribute("embedded")),t.entityLinks!==void 0&&(this.runtimeConfig={...this.runtimeConfig,entityLinks:L(t.entityLinks)}),t.enableEntityLinks!==void 0&&(this.runtimeConfig={...this.runtimeConfig,enableEntityLinks:t.enableEntityLinks!==!1}),t.entityLinkTarget!==void 0&&(this.runtimeConfig={...this.runtimeConfig,entityLinkTarget:t.entityLinkTarget==="_blank"?"_blank":"_self"}),t.callbacks&&(this.callbacks={...this.callbacks,...t.callbacks}),this.render(),this}updateConfig(t={}){return this.setConfig(t),this}configure(t={}){return this.setConfig(t)}emit(t,e={}){var a,c,l;const i={...e,chatbot:this};typeof this.dispatchEvent=="function"&&typeof CustomEvent<"u"&&this.dispatchEvent(new CustomEvent(`ialpha:${t}`,{detail:i,bubbles:!0,composed:!0}));const n=Vt[t]||`on${t.charAt(0).toUpperCase()}${t.slice(1)}`,s=`on${t.charAt(0).toUpperCase()}${t.slice(1)}`,r=((a=this.callbacks)==null?void 0:a[t])||((c=this.callbacks)==null?void 0:c[n])||((l=this.callbacks)==null?void 0:l[s]);typeof r=="function"&&r(i,this)}open(){if(this.activeConversationId||this.createConversation(),this.windowState=this.config.persistWindowState&&!this.isEmbedded?this.persistedWindowState:"normal",!this.windowPosition){const t=typeof this.getAttribute=="function"?this.config.launcherPlacement:"floating";this.windowPosition=Jt(t)}this.persistState(),this.render(),this.scrollToBottom(),this.emit("open",{conversation:this.activeConversation})}close(){if(this.abort(),this.isEmbedded){this.windowState="normal",this.render(),this.emit("close",{conversation:this.activeConversation});return}this.windowState="hidden",this.persistState(),this.render(),this.emit("close",{conversation:this.activeConversation})}minimize(){this.isEmbedded||(this.windowState="hidden",this.persistState(),this.render(),this.emit("minimize",{conversation:this.activeConversation}))}toggleFullscreen(){this.isEmbedded||(this.windowState=this.windowState==="fullscreen"?"normal":"fullscreen",this.persistedWindowState=this.windowState,this.sidebarCollapsed=!1,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.persistState(),this.render(),this.emit("fullscreen",{state:this.windowState}))}toggleSidebar(){this.windowState==="fullscreen"&&(this.sidebarCollapsed=!this.sidebarCollapsed,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render(),this.emit("sidebar",{collapsed:this.sidebarCollapsed}))}getRootPositionStyle(){if(!this.windowPosition||this.windowState==="hidden"||this.windowState==="fullscreen"||this.isEmbedded)return"";const t=typeof window<"u"?window.innerWidth:1024,e=typeof window<"u"?window.innerHeight:768,i=t<=760?Math.max(300,t-24):420,n=this.config.launcherPlacement==="external"?Math.min(680,e-96):Math.min(600,e-150),s=z(this.windowPosition.left,this.windowPosition.top,i,n);return this.windowPosition=s,`left: ${Math.round(s.left)}px; top: ${Math.round(s.top)}px; right: auto; bottom: auto;`}startWindowDrag(t){var r,a,c,l;if(this.isEmbedded||this.windowState==="fullscreen"||t.button!==0||typeof document>"u"||(a=(r=t.target)==null?void 0:r.closest)!=null&&a.call(r,".headerActions, input, textarea, select, a, details, summary"))return;t.preventDefault();const e=(c=this.shadowRoot)==null?void 0:c.querySelector(".root"),i=(l=this.shadowRoot)==null?void 0:l.querySelector(".window");if(!e||!i||!e.getBoundingClientRect||!i.getBoundingClientRect)return;const n=e.getBoundingClientRect(),s=i.getBoundingClientRect();this.dragState={startX:t.clientX,startY:t.clientY,left:n.left,top:n.top,width:s.width,height:s.height,moved:!1},this.windowPosition={left:Math.round(n.left),top:Math.round(n.top)},e.style.left=`${this.windowPosition.left}px`,e.style.top=`${this.windowPosition.top}px`,e.style.right="auto",e.style.bottom="auto",this.dragMoveHandler=p=>this.moveWindowDrag(p),this.dragEndHandler=()=>this.stopWindowDrag(!0),document.addEventListener("pointermove",this.dragMoveHandler),document.addEventListener("pointerup",this.dragEndHandler,{once:!0})}moveWindowDrag(t){var r;if(!this.dragState)return;const e=t.clientX-this.dragState.startX,i=t.clientY-this.dragState.startY;(Math.abs(e)>3||Math.abs(i)>3)&&(this.dragState.moved=!0);const n=z(this.dragState.left+e,this.dragState.top+i,this.dragState.width,this.dragState.height);this.windowPosition=n;const s=(r=this.shadowRoot)==null?void 0:r.querySelector(".root");s&&(s.style.left=`${n.left}px`,s.style.top=`${n.top}px`,s.style.right="auto",s.style.bottom="auto")}stopWindowDrag(t=!1){var i;this.dragMoveHandler&&typeof document<"u"&&document.removeEventListener("pointermove",this.dragMoveHandler),this.dragMoveHandler=null,this.dragEndHandler=null;const e=!!((i=this.dragState)!=null&&i.moved);t&&e&&(this.persistState(),this.suppressDragEndClick()),this.dragState=null}clearSuppressedClick(){this.suppressNextClick=!1,this.suppressClickHandler&&typeof document<"u"&&document.removeEventListener("click",this.suppressClickHandler,!0),this.suppressClickTimer&&typeof clearTimeout=="function"&&clearTimeout(this.suppressClickTimer),this.suppressClickHandler=null,this.suppressClickTimer=null}suppressDragEndClick(){this.clearSuppressedClick(),this.suppressNextClick=!0,typeof document<"u"&&(this.suppressClickHandler=t=>{t.preventDefault(),t.stopPropagation(),this.clearSuppressedClick()},document.addEventListener("click",this.suppressClickHandler,{capture:!0,once:!0})),typeof setTimeout=="function"&&(this.suppressClickTimer=setTimeout(()=>this.clearSuppressedClick(),120))}abort(){this.abortController&&(this.abortController.abort(),this.abortController=null,this.stopProcessingTimer(),this.emit("abort",{conversation:this.activeConversation}))}startProcessingTimer(t){this.stopProcessingTimer(),typeof setInterval=="function"&&(this.processingTimer=setInterval(()=>{if(!(t!=null&&t.streaming)){this.stopProcessingTimer();return}this.updateProcessingTimerLabel(t)},1e3))}updateProcessingTimerLabel(t){var n;const i=[...((n=this.shadowRoot)==null?void 0:n.querySelectorAll('[data-ref="thinking-timer"]'))||[]].find(s=>s.getAttribute("data-message-id")===t.id);i&&(i.textContent=`Traitement en cours depuis ${H(t)||"0s"}`)}updateStreamingMessageContent(t){var i;const e=[...((i=this.shadowRoot)==null?void 0:i.querySelectorAll('[data-ref="assistant-content"]'))||[]].find(n=>n.getAttribute("data-message-id")===t.id);return e?(e.innerHTML=_(t.content,this.config),!0):!1}stopProcessingTimer(){this.processingTimer&&typeof clearInterval=="function"&&clearInterval(this.processingTimer),this.processingTimer=null}client(){const{baseUrl:t,token:e,apiKey:i}=this.config;return new Z({baseUrl:t,token:e,apiKey:i})}updatePromptStats(t){const e=R(t);if(!e||j(e))return null;const i=this.promptStats[e]||{count:0,positiveFeedback:0,negativeFeedback:0};return this.promptStats[e]={count:Number(i.count||0)+1,lastUsedAt:g(),positiveFeedback:Number(i.positiveFeedback||0),negativeFeedback:Number(i.negativeFeedback||0)},e}getTopPromptStats(t=3){return Object.entries(this.promptStats||{}).map(([e,i])=>({prompt:e,stats:i})).filter(({prompt:e})=>!j(e)&&e.length<=140).sort((e,i)=>{var s,r,a,c;const n=Number(((s=i.stats)==null?void 0:s.count)||0)-Number(((r=e.stats)==null?void 0:r.count)||0);return n!==0?n:new Date(((a=i.stats)==null?void 0:a.lastUsedAt)||0).getTime()-new Date(((c=e.stats)==null?void 0:c.lastUsedAt)||0).getTime()}).slice(0,t)}getDynamicSuggestions(){var s,r;const t=this.config;if(!t.enableDynamicSuggestions)return[];const e=this.getTopPromptStats(t.maxDynamicSuggestions).map(a=>a.prompt),i=((s=[...this.messages].reverse().find(a=>a.type==="user"))==null?void 0:s.originalPrompt)||((r=[...this.messages].reverse().find(a=>a.type==="user"))==null?void 0:r.content),n=Object.entries(this.promptStats||{}).filter(([,a])=>Number((a==null?void 0:a.positiveFeedback)||0)>0).sort((a,c)=>{var l,p;return Number(((l=c[1])==null?void 0:l.positiveFeedback)||0)-Number(((p=a[1])==null?void 0:p.positiveFeedback)||0)}).map(([a])=>a);return dt([...e,i,...n,...t.suggestions]).filter(a=>!j(a)&&!a.includes(`
`)&&a.length<=140).slice(0,t.maxDynamicSuggestions)}fillPrompt(t){var n;const e=(n=this.shadowRoot)==null?void 0:n.querySelector('[data-ref="input"]'),i=String(t??"");this.composerValue=i,e&&(e.value=i,e.focus({preventScroll:!0})),this.render(),this.restoreComposerFocus(i.length,i.length)}handleSuggestion(t){var i,n;const e=String(t??"").trim();if(e){if(this.messages.length===0||this.config.sendOnSuggestionClick){this.composerPanelOpen=!1,this.send(e);return}this.fillPrompt(e),this.composerPanelOpen=!1,(n=(i=this.shadowRoot)==null?void 0:i.querySelector(".composerInsights"))==null||n.remove()}}toggleComposerPanel(){this.isLoading||!this.canShowPromptEnrichmentMenu()||(this.composerPanelOpen=!this.composerPanelOpen,this.agentMenuOpen=!1,this.render())}toggleRecentPrompts(){this.getTopPromptStats(3).length!==0&&(this.recentPromptsOpen=!this.recentPromptsOpen,this.render())}canShowPromptEnrichmentMenu(){return this.config.enablePromptEnrichment&&!this.isChatGPTSelected()&&this.composerValue.trim().length>0}togglePromptEnrichment(t){if(!t||!this.config.enablePromptEnrichment||this.isLoading||this.isChatGPTSelected())return;const e=new Set(this.selectedPromptEnrichments);e.has(t)?e.delete(t):e.add(t),this.selectedPromptEnrichments=[...e],this.composerPanelOpen=!0,this.render()}buildFinalPrompt(t,e=[]){const i=String(t??"").trim();if(!this.config.enablePromptEnrichment||this.isChatGPTSelected())return i;const n=e.map(r=>{var a;return(a=B.find(c=>c.id===r))==null?void 0:a.constraint}).filter(Boolean),s=dt([...this.config.defaultPromptConstraints,...n]);return s.length===0?i:`${i}
Contraintes de reponse :
${s.map(r=>`- ${r}`).join(`
`)}`}createConversation(t="Nouvelle conversation"){if(!this.canCreateConversation)return this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render(),this.activeConversation;const e={id:N("conv"),title:t,messages:[],createdAt:g(),updatedAt:g()};return this.conversations.unshift(e),this.activeConversationId=e.id,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:e,conversations:this.conversations}),e}selectConversation(t){this.conversations.some(e=>e.id===t&&!e.archivedAt)&&(this.activeConversationId=t,this.conversationDropdownOpen=!1,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.persistState(),this.render(),this.scrollToBottom(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}))}getConversationMenuPosition(t){if(!(t!=null&&t.getBoundingClientRect))return{top:0,left:0};const e=t.getBoundingClientRect(),i=170,n=122,s=8,r=typeof window<"u"?window.innerWidth:1024,a=typeof window<"u"?window.innerHeight:768,c=Math.min(Math.max(s,e.right-i),r-i-s),l=e.bottom+4;return{top:l+n>a-s?Math.max(s,e.top-n-4):l,left:c}}toggleConversationMenu(t,e){if(this.activeMenuConversationId===t){this.activeMenuConversationId=null,this.activeMenuPosition=null,this.render();return}this.activeMenuConversationId=t,this.activeMenuPosition=this.getConversationMenuPosition(e),this.agentMenuOpen=!1,this.render()}toggleConversationDropdown(){this.conversationDropdownOpen=!this.conversationDropdownOpen,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render()}toggleArchivedConversations(){this.showArchivedConversations=!this.showArchivedConversations,this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render()}toggleAgentMenu(){if(this.isLoading)return;const t=!!(this.activeMenuConversationId||this.conversationDropdownOpen);this.agentMenuOpen=!this.agentMenuOpen,this.activeMenuConversationId=null,this.conversationDropdownOpen=!1,(t||!this.syncAgentMenuDom())&&this.render()}selectAgent(t){this.isLoading||!t||(this.selectedAgent=t,this.isChatGPTSelected()&&(this.selectedPromptEnrichments=[],this.composerPanelOpen=!1),this.agentMenuOpen=!1,this.persistState(),this.syncAgentSelectionDom()||this.render())}isChatGPTSelected(){return String(this.selectedAgent??"").trim().toLowerCase()==="chatgpt"}syncAgentSelectionDom(){var r,a,c;const t=this.shadowRoot;if(!t)return!1;const e=this.getSelectedAgent(),i=e.label||e.value,n=t.querySelector(".agentPickerButton"),s=n==null?void 0:n.querySelector("span");if(!n||!s)return!1;if(n.setAttribute("aria-label",`Modele ${i}`),n.setAttribute("aria-expanded","false"),n.setAttribute("data-tooltip",i),s.textContent=M(i),(r=t.querySelector(".agentPickerMenu"))==null||r.remove(),!this.canShowPromptEnrichmentMenu())(a=t.querySelector(".composerInsights"))==null||a.remove(),(c=t.querySelector(".composerToolButton"))==null||c.remove();else if(!t.querySelector(".composerToolButton")){const l=t.querySelector('[data-ref="input"]');if(!(l!=null&&l.parentElement))return!1;const p=document.createElement("button");p.className="composerToolButton",p.type="button",p.setAttribute("aria-label","Affiner la demande"),p.setAttribute("data-tooltip","Affiner"),p.setAttribute("data-tooltip-position","top"),p.setAttribute("data-action","toggle-composer-panel"),p.innerHTML=u("lightbulb"),p.addEventListener("mouseenter",()=>this.showTooltip(p)),p.addEventListener("mouseleave",()=>this.hideTooltip()),p.addEventListener("focus",()=>this.showTooltip(p)),p.addEventListener("blur",()=>this.hideTooltip()),p.addEventListener("click",h=>{h.stopPropagation(),this.hideTooltip(),this.toggleComposerPanel()}),l.parentElement.insertBefore(p,l)}return!0}syncAgentMenuDom(){var n;const t=this.shadowRoot,e=t==null?void 0:t.querySelector(".agentPicker"),i=e==null?void 0:e.querySelector(".agentPickerButton");if(!e||!i)return!1;if(i.setAttribute("aria-expanded",this.agentMenuOpen?"true":"false"),(n=e.querySelector(".agentPickerMenu"))==null||n.remove(),this.agentMenuOpen){if(typeof document>"u")return!1;const s=document.createElement("template");s.innerHTML=this.renderAgentPickerMenu(this.getSelectedAgent()).trim();const r=s.content.firstElementChild;if(!r)return!1;e.appendChild(r),this.bindAgentMenuEvents(r)}return!0}bindAgentMenuEvents(t){t.querySelectorAll("[data-tooltip]").forEach(e=>{e.addEventListener("mouseenter",()=>this.showTooltip(e)),e.addEventListener("mouseleave",()=>this.hideTooltip()),e.addEventListener("focus",()=>this.showTooltip(e)),e.addEventListener("blur",()=>this.hideTooltip()),e.addEventListener("click",()=>this.hideTooltip())}),t.querySelectorAll('[data-action="select-agent"]').forEach(e=>{e.addEventListener("click",i=>{i.stopPropagation(),this.selectAgent(e.getAttribute("data-agent"))})})}openRenameDialog(t){const e=this.conversations.find(i=>i.id===t);e&&(this.dialog={type:"rename",id:t,title:"Renommer la conversation",value:e.title},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openDeleteDialog(t){this.conversations.find(i=>i.id===t)&&(this.dialog={type:"delete",id:t,title:"Supprimer la conversation ?",text:"Cette action est irreversible."},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openArchiveDialog(t){this.conversations.find(i=>i.id===t&&!i.archivedAt)&&(this.dialog={type:"archive",id:t,title:"Archiver la conversation ?",text:"Elle sera masquee de la liste, sans etre supprimee."},this.activeMenuConversationId=null,this.agentMenuOpen=!1,this.render())}openClearDialog(){const t=this.activeConversation;!t||t.messages.length===0||(this.dialog={type:"clear",title:"Effacer la conversation ?",text:"Tous les messages de cette conversation seront supprimes."},this.render())}closeDialog(){this.dialog=null,this.render()}closeTransientOverlays(t){const e=typeof(t==null?void 0:t.composedPath)=="function"?t.composedPath():[],i=t==null?void 0:t.target,n=c=>e.some(l=>typeof(l==null?void 0:l.matches)=="function"&&l.matches(c)),s=c=>typeof(i==null?void 0:i.closest)=="function"&&i.closest(c),r=c=>n(c)||s(c);let a=!1;this.activeMenuConversationId&&!r(".conversationMenu")&&!r('[data-action="toggle-conversation-menu"]')&&(this.activeMenuConversationId=null,this.activeMenuPosition=null,a=!0),this.conversationDropdownOpen&&!r(".conversationDropdown")&&!r('[data-action="toggle-conversation-dropdown"]')&&(this.conversationDropdownOpen=!1,a=!0),this.agentMenuOpen&&!r(".agentPicker")&&!r('[data-action="toggle-agent-menu"]')&&(this.agentMenuOpen=!1,this.syncAgentMenuDom()||(a=!0)),this.composerPanelOpen&&!r(".composer")&&!r('[data-action="toggle-composer-panel"]')&&(this.composerPanelOpen=!1,a=!0),a&&(this.hideTooltip(),this.render())}confirmDialog(){var t,e;if(this.dialog){if(this.dialog.type==="rename"){const i=(t=this.shadowRoot)==null?void 0:t.querySelector('[data-ref="dialog-input"]'),n=(e=i==null?void 0:i.value)==null?void 0:e.trim();this.renameConversation(this.dialog.id,n)}this.dialog.type==="delete"&&this.deleteConversation(this.dialog.id),this.dialog.type==="archive"&&this.archiveConversation(this.dialog.id),this.dialog.type==="clear"&&this.clearConversation(),this.dialog=null,this.persistState(),this.render()}}deleteConversation(t){var e;this.conversations=this.conversations.filter(i=>i.id!==t),this.activeConversationId===t&&(this.activeConversationId=((e=this.visibleConversations[0])==null?void 0:e.id)||null),this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations})}renameConversation(t,e){const i=this.conversations.find(s=>s.id===t&&!s.archivedAt),n=String(e??"").trim();return!i||!n?null:(i.title=n,i.updatedAt=g(),this.persistState(),this.render(),this.emit("conversationchange",{conversation:i,conversations:this.conversations}),i)}archiveConversation(t){var i;const e=this.conversations.find(n=>n.id===t);return!e||e.archivedAt?null:(e.archivedAt=g(),e.updatedAt=g(),this.activeConversationId===t&&(this.activeConversationId=((i=this.visibleConversations[0])==null?void 0:i.id)||null),this.activeMenuConversationId=null,this.conversationDropdownOpen=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:this.activeConversation,conversations:this.conversations}),e)}restoreConversation(t){const e=this.conversations.find(i=>i.id===t);return!e||!e.archivedAt?null:(delete e.archivedAt,e.updatedAt=g(),this.activeConversationId=e.id,this.showArchivedConversations=!1,this.persistState(),this.render(),this.emit("conversationchange",{conversation:e,conversations:this.conversations}),e)}clearConversation(){const t=this.activeConversation;!t||t.messages.length===0||(t.messages=[],t.updatedAt=g(),this.status="",this.persistState(),this.render(),this.emit("conversationclear",{conversation:t}))}clear(){return this.clearConversation(),this}destroy(){this.abort(),this.remove()}startEditingMessage(t){this.isLoading||!this.messages.find(i=>i.id===t&&i.type==="user")||(this.editingMessageId=t,this.render())}cancelEditingMessage(){this.editingMessageId=null,this.render()}async saveEditingMessage(t){var n;const e=[...((n=this.shadowRoot)==null?void 0:n.querySelectorAll('[data-ref="edit-input"]'))||[]].find(s=>s.getAttribute("data-id")===t),i=(e==null?void 0:e.value)??"";await this.editMessage(t,i)}async copyMessage(t){const e=this.messages.find(i=>i.id===t);if(e!=null&&e.content){try{await navigator.clipboard.writeText(e.content),this.status="Message copie",this.emit("copy",{message:e,conversation:this.activeConversation})}catch{this.status="Impossible de copier le message",this.emit("error",{error:new Error(this.status),conversation:this.activeConversation})}this.render()}}async send(t){return this.submitPrompt(t,{appendUserMessage:!0})}async regenerateLastResponse(){const t=this.activeConversation;if(!t||this.isLoading)return null;const e=ct(t.messages,i=>i.type==="assistant");return e===-1?null:this.regenerateResponseFromMessage(t.messages[e].id)}async regenerateResponseFromMessage(t){const e=this.activeConversation;if(!e||this.isLoading)return null;const i=e.messages.findIndex(s=>s.id===t&&s.type==="assistant");if(i<=0)return null;const n=[...e.messages.slice(0,i)].reverse().find(s=>s.type==="user"&&s.content);return n?(e.messages.splice(i),e.updatedAt=g(),this.persistState(),this.render(),await this.submitPrompt(n.originalPrompt||n.content,{appendUserMessage:!1,sourceMessage:n,finalPrompt:n.finalPrompt,appliedEnrichments:n.appliedEnrichments||[]}),n):null}async editMessage(t,e,i={}){const n=this.activeConversation,s=String(e??"").trim();if(!n||this.isLoading||!s)return null;const r=n.messages.findIndex(l=>l.id===t&&l.type==="user");if(r===-1)return null;const a=n.messages[r];a.content=s,a.editedAt=g(),n.messages.splice(r+1);const c=n.messages.find(l=>l.type==="user");return(c==null?void 0:c.id)===a.id&&(n.title=rt(s)),n.updatedAt=g(),this.editingMessageId=null,this.persistState(),this.render(),this.emit("messageedit",{message:a,conversation:n}),i.resend!==!1&&await this.submitPrompt(s,{appendUserMessage:!1,sourceMessage:a}),a}async retryMessage(t){const e=this.activeConversation;if(!e||this.isLoading)return;const i=e.messages.findIndex(s=>s.id===t);if(i<=0)return;const n=[...e.messages.slice(0,i)].reverse().find(s=>s.type==="user"&&s.content);n&&(e.messages.splice(i,1),e.updatedAt=g(),this.persistState(),this.render(),await this.submitPrompt(n.originalPrompt||n.content,{appendUserMessage:!1,sourceMessage:n,finalPrompt:n.finalPrompt,appliedEnrichments:n.appliedEnrichments||[]}))}findPromptForAssistant(t){const e=this.messages.findIndex(i=>i.id===t);return e<=0?null:[...this.messages.slice(0,e)].reverse().find(i=>i.type==="user"&&i.content)||null}modifyQuestionFromMessage(t){const e=this.findPromptForAssistant(t);e&&this.fillPrompt(e.originalPrompt||e.content)}async summarizeResponse(t){const e=this.messages.find(i=>i.id===t&&i.type==="assistant");!(e!=null&&e.content)||this.isLoading||await this.submitPrompt(`Resume ta reponse precedente de maniere courte et exploitable :
${e.content}`,{appendUserMessage:!0,trackStats:!1,preservePromptWhitespace:!0})}async deepenResponse(t){const e=this.messages.find(i=>i.id===t&&i.type==="assistant");!(e!=null&&e.content)||this.isLoading||await this.submitPrompt(`Approfondis la reponse precedente avec plus de details metier, sans inventer :
${e.content}`,{appendUserMessage:!0,trackStats:!1,preservePromptWhitespace:!0})}setMessageFeedback(t,e){const i=this.activeConversation,n=["positive","negative"].includes(e)?e:null;if(!i||!n)return null;const s=i.messages.find(r=>r.id===t&&r.type==="assistant");return!s||s.streaming?null:n==="negative"?(this.activeFeedbackMessageId=s.id,this.render(),s):(s.feedback=s.feedback===n?null:n,s.feedbackReason=null,this.activeFeedbackMessageId=null,s.feedback==="positive"&&this.recordFeedback(s,"positive"),i.updatedAt=g(),this.persistState(),this.render(),this.emit("feedback",{message:s,feedback:s.feedback,conversation:i}),s)}recordFeedback(t,e,i=null){const n=this.activeConversation;if(!n||!t)return;const s=this.findPromptForAssistant(t.id),r=(s==null?void 0:s.originalPrompt)||(s==null?void 0:s.content)||t.originalPrompt||"",a=R(r);if(a){const c=this.promptStats[a]||{count:0,lastUsedAt:g(),positiveFeedback:0,negativeFeedback:0};this.promptStats[a]={count:Number(c.count||0),lastUsedAt:c.lastUsedAt||g(),positiveFeedback:Number(c.positiveFeedback||0)+(e==="positive"?1:0),negativeFeedback:Number(c.negativeFeedback||0)+(e==="negative"?1:0)}}this.feedback.push({messageId:t.id,conversationId:n.id,prompt:r,normalizedPrompt:a,rating:e,reason:i,createdAt:g()})}setNegativeFeedbackReason(t,e){const i=this.activeConversation,n=this.messages.find(s=>s.id===t&&s.type==="assistant");return!i||!n||n.streaming?null:(n.feedback="negative",n.feedbackReason=e,this.activeFeedbackMessageId=null,this.recordFeedback(n,"negative",e),i.updatedAt=g(),this.persistState(),this.render(),this.emit("feedback",{message:n,feedback:n.feedback,reason:e,conversation:i}),n)}async submitPrompt(t,e={}){var k,w;this.activeConversationId||this.createConversation();const i=(k=this.shadowRoot)==null?void 0:k.querySelector('[data-ref="input"]'),n=(t??(i==null?void 0:i.value)??"").trim(),s=e.preservePromptWhitespace?n:re(n);if(!s||this.isLoading)return;const r=this.activeConversation;if(!r)return;i&&(i.value=""),this.composerValue="";const a=this.isChatGPTSelected(),c=a?[]:Array.isArray(e.appliedEnrichments)?e.appliedEnrichments:[...this.selectedPromptEnrichments],l=e.finalPrompt||this.buildFinalPrompt(s,c);this.composerPanelOpen=!1;let p=e.sourceMessage||[...r.messages].reverse().find(m=>m.type==="user"&&m.content===s);e.appendUserMessage!==!1?(r.messages.push({id:N("msg"),type:"user",content:s,originalPrompt:s,finalPrompt:l,appliedEnrichments:c,timestamp:g()}),p=r.messages[r.messages.length-1]):p&&(p.originalPrompt=p.originalPrompt||s,p.finalPrompt=l,p.appliedEnrichments=c),r.messages.filter(m=>m.type==="user").length===1&&(r.title=rt(s));const h={id:N("msg"),type:"assistant",content:"",streaming:!0,phase:"thinking",timestamp:g(),startedAt:g(),originalPrompt:s,finalPrompt:l,appliedEnrichments:c};r.messages.push(h),r.updatedAt=g(),this.isLoading=!0,this.status="",this.selectedPromptEnrichments=[],this.abortController=new AbortController,this.persistState(),this.render(),this.startProcessingTimer(h),this.scrollToBottom(),e.appendUserMessage!==!1&&this.emit("message",{message:p,conversation:r});try{let m=0,A=0;const P=c.map(x=>{var $;return($=B.find(K=>K.id===x))==null?void 0:$.systemPromptEnrichmentID}).filter(x=>typeof x=="number"),V=s,G={model:this.selectedAgent,signal:this.abortController.signal,systemPromptEnrichmentIDs:a?void 0:P};for await(const x of this.client().chat.stream(V,G)){if(lt(x)||lt(`${h.content}${x}`))throw ce(`${h.content}${x}`);const $=pe(x);for(const K of $){if((w=this.abortController)!=null&&w.signal.aborted)throw new DOMException("Aborted","AbortError");m+=1,h.phase="streaming",h.content+=K,r.updatedAt=g();const mt=Date.now();(m===1||$.length>1||mt-A>60)&&(A=mt,this.updateStreamingMessageContent(h)||this.render(),this.scrollToBottom()),$.length>1&&await he(14)}}h.content=ot(h.content),h.streaming=!1,h.phase="done",h.completedAt=g(),this.status="",this.emit("response",{message:h,conversation:r})}catch(m){h.streaming=!1,h.completedAt=g(),h.cancelled=(m==null?void 0:m.name)==="AbortError",h.phase=h.cancelled?"cancelled":"error",h.error=!h.cancelled,h.error&&(h.errorDetail=ue(m)),h.content=h.cancelled?"Requete annulee.":ge(m),this.status=h.cancelled?"Requete annulee":me(m),this.emit(h.cancelled?"abort":"error",{error:m,message:h,conversation:r})}finally{this.isLoading=!1,this.abortController=null,this.stopProcessingTimer(),e.trackStats!==!1&&this.updatePromptStats((p==null?void 0:p.originalPrompt)||s),r.updatedAt=g(),this.persistState(),this.render(),this.scrollToBottom()}}loadState(){var t,e;try{const i=localStorage.getItem(this.storageKey);if(!i)return;const n=JSON.parse(i);this.conversations=Array.isArray(n.conversations)?n.conversations:[],this.conversations.forEach(r=>{Array.isArray(r.messages)&&r.messages.forEach(a=>{a!=null&&a.streaming&&(a.streaming=!1,a.cancelled=!0,a.completedAt=a.completedAt||g(),a.content||(a.content="Requete interrompue."))})}),this.promptStats=n.promptStats&&typeof n.promptStats=="object"?n.promptStats:{},this.feedback=Array.isArray(n.feedback)?n.feedback:[],this.userPreferences={sendOnSuggestionClick:!1,...n.userPreferences&&typeof n.userPreferences=="object"?n.userPreferences:{}};const s=this.conversations.find(r=>r.id===n.activeConversationId&&!r.archivedAt);this.activeConversationId=(s==null?void 0:s.id)||((t=this.visibleConversations[0])==null?void 0:t.id)||null,this.selectedAgent=n.selectedAgent||((e=this.config.agents[0])==null?void 0:e.value)||"mistral",this.sidebarCollapsed=!!n.sidebarCollapsed,this.windowPosition=et(n.windowPosition),this.config.persistWindowState&&!this.isEmbedded&&(this.persistedWindowState=it(n.lastWindowState||n.windowState)||"normal")}catch{this.conversations=[],this.activeConversationId=null,this.promptStats={},this.feedback=[],this.userPreferences={sendOnSuggestionClick:!1},this.windowPosition=null,this.persistedWindowState="normal"}}persistState(){try{localStorage.setItem(this.storageKey,JSON.stringify({version:2,conversations:this.conversations,activeConversationId:this.activeConversationId,selectedAgent:this.selectedAgent,windowState:this.windowState,lastWindowState:this.persistedWindowState,sidebarCollapsed:this.sidebarCollapsed,promptStats:this.promptStats,feedback:this.feedback,userPreferences:this.userPreferences,windowPosition:this.windowPosition}))}catch{}}scrollToBottom(){const t=typeof requestAnimationFrame=="function"?i=>requestAnimationFrame(()=>requestAnimationFrame(i)):i=>setTimeout(i,0),e=()=>{var n;const i=(n=this.shadowRoot)==null?void 0:n.querySelector('[data-ref="messages"]');i&&(i.scrollTop=i.scrollHeight)};t(e),typeof setTimeout=="function"&&setTimeout(e,50)}restoreConversationSearchFocus(t,e,i){(typeof requestAnimationFrame=="function"?requestAnimationFrame:s=>setTimeout(s,0))(()=>{var r;const s=(r=this.shadowRoot)==null?void 0:r.querySelector(`[data-action="search-conversations"][data-search-scope="${t}"]`);if(s&&(s.focus({preventScroll:!0}),typeof s.setSelectionRange=="function")){const a=s.value.length;s.setSelectionRange(e??a,i??a)}})}restoreComposerFocus(t,e){(typeof requestAnimationFrame=="function"?requestAnimationFrame:n=>setTimeout(n,0))(()=>{var s;const n=(s=this.shadowRoot)==null?void 0:s.querySelector('[data-ref="input"]');if(n&&(n.focus({preventScroll:!0}),typeof n.setSelectionRange=="function")){const r=n.value.length;n.setSelectionRange(t??r,e??r)}})}preventScrollChaining(t){(typeof t.composedPath=="function"?t.composedPath():[]).find(n=>{var s;return!(n instanceof Element)||!((s=this.shadowRoot)!=null&&s.contains(n))?!1:n.scrollHeight>n.clientHeight||n.scrollWidth>n.clientWidth})&&t.stopPropagation()}renderConversations(){const t=this.showArchivedConversations,e=this.searchConversations(this.conversationSearchQuery,{includeArchived:t}).filter(n=>t?n.archivedAt:!n.archivedAt);return(t?this.archivedConversations.length:this.visibleConversations.length)===0?`<div class="conversationMeta" style="padding: 10px;">${t?"Aucune conversation archivee":"Aucune conversation"}</div>`:e.length===0?'<div class="conversationMeta" style="padding: 10px;">Aucun resultat</div>':e.map(n=>`
      <div class="conversationRow ${n.id===this.activeConversationId?"conversationRow--active":""} ${t?"conversationRow--archived":""}" data-conversation-id="${d(n.id)}">
        <button class="conversationMain" type="button" data-action="${t?"restore-conversation":"select-conversation"}" data-id="${d(n.id)}">
          <span>
            <span class="conversationTitle" data-tooltip="${d(n.title)}">${d(n.title)}</span>
            <span class="conversationMeta">${t?"Arch.":d(at(n.updatedAt)||se(n.updatedAt))}</span>
          </span>
        </button>
        <span class="conversationActions">
          ${t?`<button class="iconButton iconButton--dark" type="button" aria-label="Restaurer" data-tooltip="Restaurer" data-tooltip-align="left" data-tooltip-position="bottom" data-action="restore-conversation" data-id="${d(n.id)}">${u("unarchive")}</button>`:`<button class="iconButton iconButton--dark" type="button" aria-label="Actions" data-tooltip="Actions" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-conversation-menu" data-id="${d(n.id)}">${u("dots")}</button>`}
        </span>
      </div>
    `).join("")}renderRecentPromptsMenu(){const t=this.getTopPromptStats(3);return t.length===0?"":`
      <div class="sidebarRecent">
        <button class="sidebarRecentToggle ${this.recentPromptsOpen?"sidebarRecentToggle--active":""}" type="button" data-action="toggle-recent-prompts" aria-expanded="${this.recentPromptsOpen?"true":"false"}" data-tooltip="Questions fréquentes">
          <span>Questions fréquentes</span>
          ${u(this.recentPromptsOpen?"chevronUp":"chevronDown")}
        </button>
        ${this.recentPromptsOpen?`
          <div class="sidebarRecentPanel">
            <div class="questionSectionTitle">Questions</div>
            <div class="questionList">
              ${t.map(({prompt:e,stats:i})=>{const n=q(e),s=at(i==null?void 0:i.lastUsedAt);return`
                  <button class="questionRow" type="button" data-action="suggestion" data-prompt="${d(e)}" data-tooltip="${d(e)}">
                    <span class="questionTitle">${d(n)}</span>
                    <span class="questionMeta">${d(s)}</span>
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
            <button class="promptChip" type="button" data-action="suggestion" data-prompt="${d(e)}" data-tooltip="${d(e)}">
              <span>${d(q(e))}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderPromptEnrichments(){return this.config.enablePromptEnrichment?`
      <div class="insightBlock">
        <div class="insightHeader"><span>Affiner la demande</span><span>Optionnel</span></div>
        <div class="promptChipRow">
          ${B.map(t=>`
              <button class="promptChip ${this.selectedPromptEnrichments.includes(t.id)?"promptChip--active":""}" type="button" data-action="toggle-enrichment" data-enrichment="${d(t.id)}">
                <span data-tooltip="${d(t.label)}">${d(M(t.label))}</span>
              </button>
            `).join("")}
        </div>
      </div>
    `:""}renderComposerInsights(){if(!this.canShowPromptEnrichmentMenu()||!this.composerPanelOpen)return"";const t=this.renderPromptEnrichments();return t?`<div class="composerInsights">${t}</div>`:""}renderConversationDropdown(){return this.conversationDropdownOpen?`
      <div class="conversationDropdown">
        <div class="conversationDropdownHeader">
          <span class="conversationDropdownActions">
            <button class="iconButton iconButton--dark ${this.showArchivedConversations?"iconButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-archives">${u(this.showArchivedConversations?"message":"archive")}</button>
            <button class="iconButton iconButton--dark" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-align="left" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${u("plus")}</button>
          </span>
        </div>
        <div class="conversationSearch">
          <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="dropdown" value="${d(this.conversationSearchQuery)}" placeholder="Rechercher..." />
        </div>
        ${this.renderRecentPromptsMenu()}
        <div class="conversationSectionTitle">${this.showArchivedConversations?"Archives":"Conversations"}</div>
        <div class="conversationDropdownList">${this.renderConversations()}</div>
      </div>
    `:""}renderMobileConversationSelect(){return`
      <div class="mobileConversationBar">
        <select class="conversationSelect" data-action="mobile-select-conversation">
          ${this.visibleConversations.map(t=>`
            <option value="${d(t.id)}" ${t.id===this.activeConversationId?"selected":""}>${d(t.title)}</option>
          `).join("")}
        </select>
        <button class="iconButton iconButton--dark" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-align="left" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation?"":"disabled"}>${u("plus")}</button>
      </div>
    `}renderAssistantIcon(){const t=this.config;return t.assistantAvatarUrl&&F(t.assistantAvatarUrl)?`<img src="${d(t.assistantAvatarUrl)}" alt="" loading="lazy" />`:u(t.assistantIcon)}renderLauncher(){const t=this.config;return`
      <button class="launcher launcher--${t.launcherVariant==="button"?"button":"bubble"}" type="button" aria-label="Ouvrir le chatbot" data-action="open">
        ${this.renderAssistantIcon()}
        <span class="launcherLabel">${d(t.launcherLabel)}</span>
      </button>
    `}renderWelcome(){const t=this.config,e=t.suggestions;return`
      <div class="welcome">
        <div class="welcomeInner">
          <div class="welcomeIcon">${this.renderAssistantIcon()}</div>
          <h3 class="welcomeTitle">${d(t.welcomeTitle)}</h3>
          <p class="welcomeText">${d(t.welcomeText)}</p>
          <div class="suggestions">
            ${e.slice(0,Math.max(0,t.maxDynamicSuggestions||3)).map(i=>`
              <button class="suggestion" type="button" data-action="suggestion" data-prompt="${d(i)}" data-tooltip="${d(i)}">
                <span>${d(q(i,96))}</span>
              </button>
            `).join("")}
          </div>
        </div>
      </div>
    `}renderMessages(){return this.messages.length===0?this.renderWelcome():`
      <div class="messageList">
        ${this.messages.map(t=>this.renderMessage(t)).join("")}
      </div>
    `}getMessageReferences(t,e){return e.flatMap(i=>{const n=t==null?void 0:t[i];return n?Array.isArray(n)?n:[n]:[]})}renderReferenceItem(t,e){const i=typeof t=="string"?{title:t}:t||{},n=i.url||i.href||i.link,s=i.title||i.label||i.name||n||(e==="document"?"Document":"Source"),r=i.page?` p. ${i.page}`:i.type?` ${i.type}`:"",a=`${s}${r}`,c=`${u(e==="document"?"file":"external")}<span class="messageReferenceLabel" data-tooltip="${d(a)}">${d(a)}</span>`;return n&&F(n)?`<a class="messageReference" href="${d(n)}" target="_blank" rel="noopener noreferrer">${c}</a>`:`<span class="messageReference">${c}</span>`}renderMessageReferences(t){const e=this.getMessageReferences(t,["sources","citations"]),i=this.getMessageReferences(t,["documents","attachments"]),n=[...e.map(s=>this.renderReferenceItem(s,"source")),...i.map(s=>this.renderReferenceItem(s,"document"))];return n.length?`<div class="messageReferences">${n.join("")}</div>`:""}renderThinkingState(t){if(!t.streaming||t.content)return"";const e=H(t)||"0s";return`
      <div class="messageThinking" role="status" aria-live="polite">
        <div class="messageThinkingLabel" data-ref="thinking-timer" data-message-id="${d(t.id)}">Traitement en cours depuis ${d(e)}</div>
        <div class="messageThinkingDivider" aria-hidden="true"></div>
        <div class="messageThinkingBody" aria-hidden="true"></div>
        <div class="messageThinkingState">En r&eacute;flexion</div>
      </div>
    `}renderWorkSummary(t){if(t.streaming||!t.completedAt||!t.startedAt)return"";const e=H(t);return e?`
      <div class="messageWorkSummary">
        <div class="messageWorkSummaryLabel">
          <span>A travaill&eacute; pendant ${d(e)}</span>
          <span class="messageWorkSummaryChevron" aria-hidden="true">&rsaquo;</span>
        </div>
        <div class="messageWorkSummaryDivider" aria-hidden="true"></div>
      </div>
    `:""}renderFeedbackPanel(t){return this.activeFeedbackMessageId!==t.id?"":`
      <div class="feedbackPanel">
        <div class="feedbackPanelTitle">Pourquoi cette réponse ne convient pas ?</div>
        <div class="feedbackReasonList">
          ${Wt.map(e=>`
            <button class="promptChip" type="button" data-action="feedback-reason" data-id="${d(t.id)}" data-reason="${d(e)}">
              <span>${d(e)}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderOutOfScopeSuggestions(t){return!this.config.enableOutOfScopeSuggestions||t.streaming||!le(t.content)?"":`
      <div class="outOfScopePanel">
        <div class="outOfScopeTitle">Question hors périmètre détectée. Essayez plutôt :</div>
        <div class="promptChipRow">
          ${Ut.map(e=>`
            <button class="promptChip" type="button" data-action="suggestion" data-prompt="${d(e.prompt)}" data-tooltip="${d(e.prompt)}">
              <span>${d(M(e.label))}</span>
            </button>
          `).join("")}
        </div>
      </div>
    `}renderMessage(t){var r;const e=t.type==="assistant"?_(t.content,this.config):d(t.content),i=t.type!=="assistant"||!t.streaming||!!t.content,n=ct(this.messages,a=>a.type==="assistant"),s=n!==-1&&((r=this.messages[n])==null?void 0:r.id)===t.id;return t.type==="user"?this.editingMessageId===t.id?`
          <div class="messageRow messageRow--user messageRow--editing">
            <div class="messageUser">
              <div class="messageEdit">
                <textarea class="messageEditTextarea" data-ref="edit-input" data-id="${d(t.id)}">${d(t.content)}</textarea>
                <div class="messageEditActions">
                  <button class="dialogButton" type="button" data-action="cancel-edit-message">Annuler</button>
                  <button class="dialogButton dialogButton--primary" type="button" data-action="save-edit-message" data-id="${d(t.id)}">Relancer</button>
                </div>
              </div>
            </div>
          </div>
        `:`
        <div class="messageRow messageRow--user">
          <div class="messageUser">
            <div class="messageBubble messageBubble--user"><div class="messageContent">${e}</div></div>
            <span class="messageTime">${d(st(t.timestamp))}</span>
            ${t.editedAt?'<span class="messageEdited">Requête modifiée</span>':""}
            <div class="messageActions">
              <button class="iconButton iconButton--dark" type="button" aria-label="Modifier" data-tooltip="Modifier" data-tooltip-align="left" data-action="edit-message" data-id="${d(t.id)}">${u("edit")}</button>
            </div>
          </div>
        </div>
      `:`
      <div class="messageRow messageRow--assistant ${t.streaming?"messageRow--streaming":""}" data-message-id="${d(t.id)}">
        <div class="messageAssistant">
          <div class="messageAssistantHeader">
            <div class="messageAvatar">${this.renderAssistantIcon()}</div>
            <span class="messageLabel">${d(this.config.title)}</span>
            <span class="messageTime">${d(st(t.timestamp))}</span>
          </div>
          <div class="messageAssistantBody">
            ${this.renderThinkingState(t)}
            ${this.config.showWorkSummary?this.renderWorkSummary(t):""}
            ${i?`<div class="messageBubble messageBubble--assistant ${t.error?"messageBubble--error":""}"><div class="messageContent" data-ref="assistant-content" data-message-id="${d(t.id)}">${e}</div></div>`:""}
            ${this.renderOutOfScopeSuggestions(t)}
            ${this.config.debug&&t.errorDetail?`
              <details class="errorDetails">
                <summary>Detail technique</summary>
                <pre>${d(t.errorDetail)}</pre>
              </details>
            `:""}
            ${this.renderMessageReferences(t)}
            <div class="messageActions">
              ${t.streaming?"":`<button class="iconButton iconButton--dark" type="button" aria-label="Copier" data-tooltip="Copier" data-action="copy-message" data-id="${d(t.id)}">${u("copy")}</button>`}
              ${!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="${s?"Regenerer la reponse":"Regenerer depuis ce message"}" data-tooltip="${s?"Regenerer":"Regenerer depuis ici"}" data-action="regenerate-response" data-id="${d(t.id)}">${u("retry")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Modifier la question" data-tooltip="Modifier la question" data-action="modify-question" data-id="${d(t.id)}">${u("edit")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Resumer" data-tooltip="Resumer" data-action="summarize-response" data-id="${d(t.id)}">${u("message")}</button>`:""}
              ${this.config.showAdvancedResponseActions&&!t.streaming&&!t.error&&!t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Approfondir" data-tooltip="Approfondir" data-action="deepen-response" data-id="${d(t.id)}">${u("spark")}</button>`:""}
              ${t.error||t.cancelled?`<button class="iconButton iconButton--dark" type="button" aria-label="Relancer cette reponse" data-tooltip="Relancer" data-action="retry-message" data-id="${d(t.id)}">${u("retry")}</button>`:""}
              ${t.streaming?"":`<button class="iconButton iconButton--dark ${t.feedback==="positive"?"iconButton--active":""}" type="button" aria-label="Marquer comme utile" data-tooltip="Utile" data-action="message-feedback" data-feedback="positive" data-id="${d(t.id)}">${u("thumbsUp")}</button>`}
              ${t.streaming?"":`<button class="iconButton iconButton--dark ${t.feedback==="negative"?"iconButton--active":""}" type="button" aria-label="Marquer comme pas utile" data-tooltip="Pas utile" data-action="message-feedback" data-feedback="negative" data-id="${d(t.id)}">${u("thumbsDown")}</button>`}
            </div>
            ${this.renderFeedbackPanel(t)}
          </div>
        </div>
      </div>
    `}getSelectedAgent(){const t=this.config.agents;return t.find(e=>e.value===this.selectedAgent)||t[0]||{value:"mistral",label:"Mistral"}}renderAgentPicker(){const t=this.getSelectedAgent(),e=t.label||t.value;return`
      <div class="agentPicker">
        <button class="agentPickerButton" type="button" aria-label="Modele ${d(e)}" aria-haspopup="menu" aria-expanded="${this.agentMenuOpen?"true":"false"}" data-action="toggle-agent-menu" data-tooltip="${d(e)}" ${this.isLoading?"disabled":""}>
          <span>${d(M(e))}</span>
          ${u("chevronDown")}
        </button>
        ${this.agentMenuOpen?this.renderAgentPickerMenu(t):""}
      </div>
    `}renderAgentPickerMenu(t=this.getSelectedAgent()){return`
      <div class="agentPickerMenu" role="menu" aria-label="Choisir un modele">
        ${this.config.agents.map(e=>{const i=e.value===t.value,n=e.label||e.value;return`
            <button class="agentPickerOption ${i?"agentPickerOption--active":""}" type="button" role="menuitemradio" aria-checked="${i?"true":"false"}" data-action="select-agent" data-agent="${d(e.value)}" data-tooltip="${d(n)}">
              <span>${d(M(n))}</span>
              ${i?u("check"):""}
            </button>
          `}).join("")}
      </div>
    `}renderWindow(){var r,a;const t=this.config,e=this.windowState==="fullscreen",i=this.windowState==="normal",n=e&&this.sidebarCollapsed,s=this.canShowPromptEnrichmentMenu();return`
      <section class="window ${e?"window--fullscreen":""} ${i?"window--compact":""} ${n?"window--sidebarCollapsed":""}" aria-label="${d(t.title)}">
        <aside class="sidebar">
          ${e?`
            <div class="sidebarHeader sidebarHeader--fullscreen">
              <div class="sidebarToolbar">
                <div class="sidebarToolbarActions">
                  <button class="sidebarToolbarButton" type="button" aria-label="Replier la liste" data-tooltip="Replier" data-tooltip-position="bottom" data-action="toggle-sidebar">${u("sidebar")}</button>
                  <button class="sidebarToolbarButton ${this.showArchivedConversations?"sidebarToolbarButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-position="bottom" data-action="toggle-archives">${u(this.showArchivedConversations?"message":"archive")}</button>
                  <button class="sidebarToolbarButton" type="button" aria-label="Nouvelle conversation" data-tooltip="Nouvelle conversation" data-tooltip-position="bottom" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${u("edit")}</button>
                </div>
              </div>
              <div class="conversationSearch conversationSearch--fullscreen">
                <label class="conversationSearchFrame">
                  ${u("search")}
                  <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="sidebar" value="${d(this.conversationSearchQuery)}" placeholder="Rechercher" />
                </label>
              </div>
            </div>
          `:`
            <div class="sidebarHeader">
              <button class="newConversation" type="button" data-action="new-conversation" ${this.canCreateConversation&&!this.showArchivedConversations?"":"disabled"}>${u("plus")}<span>Nouvelle conversation</span></button>
              <button class="iconButton iconButton--dark ${this.showArchivedConversations?"iconButton--active":""}" type="button" aria-label="${this.showArchivedConversations?"Voir les conversations":"Voir les archives"}" data-tooltip="${this.showArchivedConversations?"Conversations":"Archives"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-archives">${u(this.showArchivedConversations?"message":"archive")}</button>
            </div>
            <div class="conversationSearch">
              <input class="conversationSearchInput" data-action="search-conversations" data-search-scope="sidebar" value="${d(this.conversationSearchQuery)}" placeholder="Rechercher..." />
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
                ${n?`<button class="iconButton iconButton--dark sidebarRestoreButton" type="button" aria-label="Afficher la liste des conversations" data-tooltip="Conversations" data-tooltip-position="bottom" data-action="toggle-sidebar">${u("sidebar")}</button>`:""}
                <div class="brandIcon">${this.renderAssistantIcon()}</div>
                <div>
                  <div class="headerTitle" data-tooltip="${d(t.title)}">${d(t.title)}</div>
                  <div class="headerSubtitle" data-tooltip="${d(t.subtitle)}">${d(t.subtitle)}</div>
                </div>
              </div>
            `:`
              <button class="conversationSelector" type="button" data-action="toggle-conversation-dropdown">
                <span class="conversationSelectorTitle" data-tooltip="${d(((r=this.activeConversation)==null?void 0:r.title)||"Nouvelle conversation")}">${d(((a=this.activeConversation)==null?void 0:a.title)||"Nouvelle conversation")}</span>
                ${u("chevronDown")}
              </button>
              ${this.renderConversationDropdown()}
            `}
            <div class="headerActions">
              ${this.isEmbedded?"":`<button class="iconButton" type="button" aria-label="${e?"Reduire":"Plein ecran"}" data-tooltip="${e?"Reduire":"Plein ecran"}" data-tooltip-align="left" data-tooltip-position="bottom" data-action="toggle-fullscreen">${u(e?"normal":"fullscreen")}</button>`}
              ${this.isEmbedded?"":`<button class="iconButton" type="button" aria-label="Fermer" data-tooltip="Fermer" data-tooltip-align="left" data-tooltip-position="bottom" data-action="close">${u("close")}</button>`}
            </div>
          </header>
          <main class="messages" data-ref="messages">${this.renderMessages()}</main>
          ${this.status&&!this.isLoading?`<div class="status">${d(this.status)}</div>`:""}
          <form class="composer" data-action="send-form">
            ${this.renderComposerInsights()}
            <div class="inputRow">
              ${this.renderAgentPicker()}
              <span class="inputDivider" aria-hidden="true"></span>
              ${s?`<button class="composerToolButton ${this.composerPanelOpen||this.selectedPromptEnrichments.length?"composerToolButton--active":""}" type="button" aria-label="Affiner la demande" data-tooltip="Affiner" data-tooltip-position="top" data-action="toggle-composer-panel" ${this.isLoading?"disabled":""}>${u("lightbulb")}</button>`:""}
              <textarea class="textarea" rows="1" data-ref="input" ${this.isLoading?"disabled":""} placeholder="${d(t.placeholder)}">${d(this.composerValue)}</textarea>
              ${this.isLoading?`<button class="send send--stop" type="button" aria-label="Arreter la generation" data-tooltip="Arreter" data-action="abort">${u("stop")}</button>`:`<button class="send" type="submit" aria-label="Envoyer">${u("send")}</button>`}
            </div>
          </form>
        </div>
      </section>
    `}renderDialog(){if(!this.dialog)return"";if(this.dialog.type==="rename")return`
        <div class="dialogOverlay" data-action="close-dialog">
          <section class="dialog" role="dialog" aria-modal="true" aria-label="${d(this.dialog.title)}" data-dialog>
            <div class="dialogHeader">${d(this.dialog.title)}</div>
            <div class="dialogBody">
              <input class="dialogInput" data-ref="dialog-input" value="${d(this.dialog.value)}" />
            </div>
            <div class="dialogActions">
              <button class="dialogButton" type="button" data-action="close-dialog">Annuler</button>
              <button class="dialogButton dialogButton--primary" type="button" data-action="confirm-dialog">Enregistrer</button>
            </div>
          </section>
        </div>
      `;const t=this.dialog.type==="delete",e=this.dialog.type==="delete"?"Supprimer":this.dialog.type==="archive"?"Archiver":"Effacer";return`
      <div class="dialogOverlay" data-action="close-dialog">
        <section class="dialog" role="dialog" aria-modal="true" aria-label="${d(this.dialog.title)}" data-dialog>
          <div class="dialogHeader">${d(this.dialog.title)}</div>
          <div class="dialogBody">${d(this.dialog.text)}</div>
          <div class="dialogActions">
            <button class="dialogButton" type="button" data-action="close-dialog">Annuler</button>
            <button class="dialogButton ${t?"dialogButton--danger":"dialogButton--primary"}" type="button" data-action="confirm-dialog">${e}</button>
          </div>
        </section>
      </div>
    `}renderConversationMenu(){const t=this.conversations.find(i=>i.id===this.activeMenuConversationId&&!i.archivedAt);if(!t)return"";const e=this.activeMenuPosition||{top:0,left:0};return`
      <div class="conversationMenu" style="top: ${Math.round(e.top)}px; left: ${Math.round(e.left)}px;">
        <button class="conversationMenuButton" type="button" data-action="rename-conversation" data-id="${d(t.id)}">${u("edit")}<span>Renommer</span></button>
        <button class="conversationMenuButton" type="button" data-action="archive-conversation" data-id="${d(t.id)}">${u("archive")}<span>Archiver</span></button>
        <button class="conversationMenuButton conversationMenuButton--danger" type="button" data-action="delete-conversation" data-id="${d(t.id)}">${u("trash")}<span>Supprimer</span></button>
      </div>
    `}showTooltip(t){var x;const e=(x=t==null?void 0:t.getAttribute)==null?void 0:x.call(t,"data-tooltip");if(!e||!this.shadowRoot)return;this.hideTooltip();const i=this.shadowRoot.querySelector(".root");if(!i)return;const n=document.createElement("div");n.className="tooltipOverlay",n.textContent=e,n.setAttribute("role","tooltip"),i.appendChild(n);const s=t.getBoundingClientRect(),r=i.getBoundingClientRect(),a=n.getBoundingClientRect(),c=8,l=8,p=Math.max(r.width,a.width+c*2),h=Math.max(r.height,a.height+c*2),k=s.left-r.left+s.width/2,w=Math.min(Math.max(c,k-a.width/2),p-a.width-c),m=s.top-r.top,A=s.bottom-r.top,P=m-a.height-l<c,V=P?Math.min(A+l,h-a.height-c):Math.max(c,m-a.height-l),G=Math.min(Math.max(10,k-w),a.width-10);n.classList.add(P?"tooltipOverlay--bottom":"tooltipOverlay--top"),n.style.left=`${Math.round(w)}px`,n.style.top=`${Math.round(V)}px`,n.style.setProperty("--tooltip-arrow-left",`${Math.round(G)}px`)}hideTooltip(){var t;(t=this.shadowRoot)==null||t.querySelectorAll(".tooltipOverlay").forEach(e=>e.remove())}render(){if(!this.shadowRoot)return;const t=this.config,e=this.isEmbedded,i=!e&&t.launcherPlacement==="inline",n=!e&&t.launcherPlacement==="external";this.shadowRoot.innerHTML=`
      <style>${Gt}</style>
      <div class="root ${e?"root--embedded":""} ${i?"root--inline":""} ${n?"root--external":""} ${this.windowState==="fullscreen"?"root--fullscreen":""} ${this.windowState==="hidden"&&!e?"":"root--open"}" style="--ialpha-primary: ${d(t.primaryColor)}; --ialpha-secondary: ${d(t.secondaryColor)}; ${this.getRootPositionStyle()}">
        ${this.windowState==="hidden"&&!e?n?"":this.renderLauncher():this.renderWindow()}
      </div>
      ${this.renderDialog()}
      ${this.renderConversationMenu()}
    `,this.bindEvents()}bindEvents(){var i,n,s,r;const t=this.shadowRoot;if(!t)return;t.querySelectorAll("[data-tooltip]").forEach(a=>{a.addEventListener("mouseenter",()=>this.showTooltip(a)),a.addEventListener("mouseleave",()=>this.hideTooltip()),a.addEventListener("focus",()=>this.showTooltip(a)),a.addEventListener("blur",()=>this.hideTooltip()),a.addEventListener("click",()=>this.hideTooltip())}),t.querySelectorAll("[data-action]").forEach(a=>{a.addEventListener("click",c=>{if(this.suppressNextClick){this.suppressNextClick=!1,c.preventDefault(),c.stopPropagation();return}const l=a.getAttribute("data-action");l==="open"&&this.open(),l==="close"&&this.close(),l==="minimize"&&this.minimize(),l==="toggle-fullscreen"&&this.toggleFullscreen(),l==="toggle-sidebar"&&this.toggleSidebar(),l==="toggle-agent-menu"&&(c.stopPropagation(),this.toggleAgentMenu()),l==="select-agent"&&(c.stopPropagation(),this.selectAgent(a.getAttribute("data-agent"))),l==="new-conversation"&&this.createConversation(),l==="select-conversation"&&this.selectConversation(a.getAttribute("data-id")),l==="toggle-conversation-menu"&&(c.stopPropagation(),this.toggleConversationMenu(a.getAttribute("data-id"),a)),l==="toggle-conversation-dropdown"&&(c.stopPropagation(),this.toggleConversationDropdown()),l==="toggle-archives"&&(c.stopPropagation(),this.toggleArchivedConversations()),l==="rename-conversation"&&(c.stopPropagation(),this.openRenameDialog(a.getAttribute("data-id"))),l==="delete-conversation"&&(c.stopPropagation(),this.openDeleteDialog(a.getAttribute("data-id"))),l==="archive-conversation"&&(c.stopPropagation(),this.openArchiveDialog(a.getAttribute("data-id"))),l==="restore-conversation"&&(c.stopPropagation(),this.restoreConversation(a.getAttribute("data-id"))),l==="clear-conversation"&&this.openClearDialog(),l==="abort"&&this.abort(),l==="suggestion"&&this.handleSuggestion(a.getAttribute("data-prompt")),l==="toggle-recent-prompts"&&(c.stopPropagation(),this.toggleRecentPrompts()),l==="toggle-composer-panel"&&(c.stopPropagation(),this.toggleComposerPanel()),l==="toggle-enrichment"&&(c.stopPropagation(),this.togglePromptEnrichment(a.getAttribute("data-enrichment"))),l==="copy-message"&&this.copyMessage(a.getAttribute("data-id")),l==="retry-message"&&this.retryMessage(a.getAttribute("data-id")),l==="regenerate-last-response"&&this.regenerateLastResponse(),l==="regenerate-response"&&this.regenerateResponseFromMessage(a.getAttribute("data-id")),l==="modify-question"&&this.modifyQuestionFromMessage(a.getAttribute("data-id")),l==="summarize-response"&&this.summarizeResponse(a.getAttribute("data-id")),l==="deepen-response"&&this.deepenResponse(a.getAttribute("data-id")),l==="message-feedback"&&this.setMessageFeedback(a.getAttribute("data-id"),a.getAttribute("data-feedback")),l==="feedback-reason"&&(c.stopPropagation(),this.setNegativeFeedbackReason(a.getAttribute("data-id"),a.getAttribute("data-reason"))),l==="edit-message"&&this.startEditingMessage(a.getAttribute("data-id")),l==="cancel-edit-message"&&this.cancelEditingMessage(),l==="save-edit-message"&&this.saveEditingMessage(a.getAttribute("data-id")),l==="close-dialog"&&this.closeDialog(),l==="confirm-dialog"&&(c.stopPropagation(),this.confirmDialog())})}),(i=t.querySelector(".header"))==null||i.addEventListener("pointerdown",a=>this.startWindowDrag(a)),t.querySelectorAll("[data-dialog]").forEach(a=>{a.addEventListener("click",c=>c.stopPropagation())}),t.addEventListener("click",a=>this.closeTransientOverlays(a)),t.addEventListener("wheel",a=>this.preventScrollChaining(a),{capture:!0,passive:!0}),(n=t.querySelector('[data-ref="dialog-input"]'))==null||n.addEventListener("keydown",a=>{a.key==="Enter"&&this.confirmDialog(),a.key==="Escape"&&(this.closeDialog(),this.closeTransientOverlays(a))}),(s=t.querySelector('[data-action="send-form"]'))==null||s.addEventListener("submit",a=>{a.preventDefault(),this.send()});const e=t.querySelector('[data-ref="input"]');e==null||e.addEventListener("keydown",a=>{a.key==="Enter"&&!a.shiftKey&&(a.preventDefault(),this.send())}),e==null||e.addEventListener("input",a=>{const c=this.composerValue.trim().length===0,l=a.target.value,p=l.trim().length===0,h=a.target.selectionStart,k=a.target.selectionEnd;this.composerValue=l,p&&(this.selectedPromptEnrichments=[],this.composerPanelOpen=!1),c!==p&&(this.render(),this.restoreComposerFocus(h,k))}),t.querySelectorAll('[data-action="search-conversations"]').forEach(a=>{a.addEventListener("input",c=>{const l=a.getAttribute("data-search-scope"),p=c.target.selectionStart,h=c.target.selectionEnd;this.conversationSearchQuery=c.target.value,this.render(),this.restoreConversationSearchFocus(l,p,h)})}),(r=t.querySelector('[data-action="mobile-select-conversation"]'))==null||r.addEventListener("change",a=>{this.selectConversation(a.target.value)})}}function U(o=D){return typeof customElements>"u"?W:(customElements.get(o)||customElements.define(o,W),customElements.get(o))}function fe(o,t={}){U(t.tagName||D);const e=typeof o=="string"?document.querySelector(o):o;if(!e)throw new Error("IAlphaChatbot.mount target not found.");const i=document.createElement(t.tagName||D);return Object.entries({baseUrl:"base-url",token:"token",apiKey:"api-key",title:"title",subtitle:"subtitle",placeholder:"placeholder",launcherLabel:"launcher-label",launcherVariant:"launcher-variant",launcherPlacement:"launcher-placement",assistantIcon:"assistant-icon",assistantAvatarUrl:"assistant-avatar-url",welcomeTitle:"welcome-title",welcomeText:"welcome-text",storageKey:"storage-key",primaryColor:"primary-color",secondaryColor:"secondary-color",debug:"debug",enableDynamicSuggestions:"enable-dynamic-suggestions",sendOnSuggestionClick:"send-on-suggestion-click",maxDynamicSuggestions:"max-dynamic-suggestions",enablePromptEnrichment:"enable-prompt-enrichment",showFrequentInSidebar:"show-frequent-in-sidebar",showComposerInsights:"show-composer-insights",enableOutOfScopeSuggestions:"enable-out-of-scope-suggestions",showWorkSummary:"show-work-summary",showAdvancedResponseActions:"show-advanced-response-actions",enableEntityLinks:"enable-entity-links",entityLinkTarget:"entity-link-target",persistWindowState:"persist-window-state",mode:"mode"}).forEach(([s,r])=>{t[s]!==void 0&&i.setAttribute(r,t[s])}),t.suggestions&&i.setAttribute("suggestions",JSON.stringify(t.suggestions)),t.agents&&i.setAttribute("agents",JSON.stringify(t.agents)),t.defaultPromptConstraints&&i.setAttribute("default-prompt-constraints",JSON.stringify(t.defaultPromptConstraints)),t.embedded&&i.setAttribute("embedded",""),t.callbacks&&(i.callbacks=t.callbacks),(t.entityLinks!==void 0||t.enableEntityLinks!==void 0||t.entityLinkTarget!==void 0)&&(i.runtimeConfig={...i.runtimeConfig||{},...t.entityLinks!==void 0?{entityLinks:L(t.entityLinks)}:{},...t.enableEntityLinks!==void 0?{enableEntityLinks:t.enableEntityLinks!==!1}:{},...t.entityLinkTarget!==void 0?{entityLinkTarget:t.entityLinkTarget==="_blank"?"_blank":"_self"}:{}}),Object.entries(t).forEach(([s,r])=>{/^on[A-Z]/.test(s)&&typeof r=="function"&&(i.callbacks={...i.callbacks||{},[s]:r})}),e.appendChild(i),i}typeof window<"u"&&window.customElements&&U();const be="ialpha-input",pt='<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 2 11 13"/><path d="m22 2-7 20-4-9-9-4z"/></svg>',ht='<svg viewBox="0 0 24 24" fill="currentColor"><rect x="7" y="7" width="10" height="10" rx="2"/></svg>',ve=`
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
`;class ut extends tt{constructor(){super(),this._isLoading=!1,this._abortController=null,this.attachShadow({mode:"open"})}static get observedAttributes(){return["placeholder","disabled"]}get isLoading(){return this._isLoading}set isLoading(t){this._isLoading=!!t,this._updateButton()}connectedCallback(){this._render()}attributeChangedCallback(){this.shadowRoot.innerHTML&&this._render()}abort(){var t;(t=this._abortController)==null||t.abort()}_render(){var n;const t=this.getAttribute("placeholder")??"Ecrivez votre message...",e=((n=this.shadowRoot.querySelector('[data-ref="input"]'))==null?void 0:n.value)??"";this.shadowRoot.innerHTML=`
      <style>${ve}</style>
      <form class="composer" data-action="send-form">
        <div class="inputRow">
          <textarea class="textarea" rows="1" part="textarea" placeholder="${d(t)}" data-ref="input" ${this.hasAttribute("disabled")?"disabled":""}></textarea>
          ${this._isLoading?`<button class="send send--stop" type="button" aria-label="Arrêter la génération" data-ref="btn" data-action="abort">${ht}</button>`:`<button class="send" type="submit" aria-label="Envoyer" data-ref="btn">${pt}</button>`}
        </div>
      </form>
    `;const i=this.shadowRoot.querySelector('[data-ref="input"]');e&&(i.value=e,this._autoResize(i)),this._setupListeners()}_updateButton(){const t=this.shadowRoot.querySelector('[data-ref="btn"]');t&&(this._isLoading?(t.className="send send--stop",t.type="button",t.setAttribute("aria-label","Arrêter la génération"),t.setAttribute("data-action","abort"),t.innerHTML=ht):(t.className="send",t.type="submit",t.setAttribute("aria-label","Envoyer"),t.removeAttribute("data-action"),t.innerHTML=pt))}_setupListeners(){const t=this.shadowRoot.querySelector(".composer"),e=this.shadowRoot.querySelector('[data-ref="input"]');!t||!e||(t.addEventListener("submit",i=>{i.preventDefault(),this._submit()}),e.addEventListener("keydown",i=>{i.key==="Enter"&&!i.shiftKey&&(i.preventDefault(),this._submit())}),e.addEventListener("input",()=>this._autoResize(e)),t.addEventListener("click",i=>{var n;i.target.closest('[data-action="abort"]')&&((n=this._abortController)==null||n.abort(),this.dispatchEvent(new CustomEvent("abort",{bubbles:!0,composed:!0})))}))}_autoResize(t){t.style.height="auto",t.style.height=`${Math.min(t.scrollHeight,130)}px`}_submit(){const t=this.shadowRoot.querySelector('[data-ref="input"]'),e=((t==null?void 0:t.value)??"").trim();!e||this._isLoading||(t.value="",this._autoResize(t),this._abortController=new AbortController,this.dispatchEvent(new CustomEvent("send",{detail:{prompt:e,signal:this._abortController.signal},bubbles:!0,composed:!0})))}}function gt(o=be){return typeof customElements>"u"?ut:(customElements.get(o)||customElements.define(o,ut),customElements.get(o))}return typeof window<"u"&&window.customElements&&gt(),f.IAlphaChatbotElement=W,f.IAlphaClient=Z,f.defineIAlphaChatbot=U,f.defineIAlphaInput=gt,f.mount=fe,f.renderAssistantContent=_,f.renderMarkdown=oe,Object.defineProperty(f,Symbol.toStringTag,{value:"Module"}),f})({});
