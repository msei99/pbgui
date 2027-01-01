/* Shared autonomous PB8/PB9 optimizer loops with version-bound endpoints. */
(function () {
  'use strict';
  var root, timer, generation = 0, optionsGeneration = 0, rows = [], selected = '', options = {}, hoursEdited = false;
  var base = '/api/optimize-v8/loops';
  var readRequests=new Map(), pollFlight=null, pollAgain=false, rentalGeneration=0, resultsFlight=null, rentalFlight=null, pollBlocked='';
  var detailFlights=new Map(),detailQueue=[],detailActive=0,auxiliaryFlights=new Map(),auxiliaryBlocked=new Map();
  var loopRenderStarted=0, restoreScrollPending=true;
  var overviewLoaded=false, initialViewWaiters=[];
  function settleInitialView(force) {
    var row=rows.find(function(item){return item.id===selected;});
    if(!force&&isLoopPanel()&&(!overviewLoaded||reportView&&row&&row.summary_only))return;
    if(!force&&reportView==='cycle'&&row&&row._detail_revision!==row.view_revision&&!cycleRows(row).some(function(cycle){return cycle.round===reportRound;}))return;
    initialViewWaiters.splice(0).forEach(function(resolve){resolve();});
  }
  function whenInitialViewReady() {
    return new Promise(function(resolve){initialViewWaiters.push(resolve);settleInitialView(false);});
  }
  function navigationTiming(name, started) {
    var key='pbgui.loop.'+name;
    var finished=performance.now();
    performance.clearMeasures(key);
    performance.measure(key,{start:started,end:finished});
    document.documentElement.setAttribute('data-pbgui-loop-'+name+'-ms',(finished-started).toFixed(1));
  }
  function saveLoopScroll() {
    var main=document.getElementById('panel-'+state.panel)||document.getElementById('main-content');
    try { sessionStorage.setItem('pbgui.loop.scroll',JSON.stringify({
      key:[selected,reportView,reportRound,reportTab,state.panel].join(':'),
      report:reportBody?reportBody.scrollTop:0,report_left:reportBody?reportBody.scrollLeft:0,main:main?main.scrollTop:0,
      tables:['loops-queue','loops-results'].map(function(panel){var table=document.querySelector('#'+panel+'-table .loop-table-scroll');return table?{top:table.scrollTop,left:table.scrollLeft}:null;})
    })); } catch (_) {}
    persistWorkflow();
  }
  function restoreLoopScroll() {
    if(!restoreScrollPending)return;
    if(rows.some(function(row){return row.summary_only&&(row.id===selected&&reportView||expanded.has(row.id)&&(state.panel==='loops-results'?row.ended:state.panel==='loops-queue'&&!row.ended));}))return;
    restoreScrollPending=false;
    try { var saved=JSON.parse(sessionStorage.getItem('pbgui.loop.scroll')||'null');
      if(!saved||saved.key!==[selected,reportView,reportRound,reportTab,state.panel].join(':'))return;
      if(reportBody){reportBody.scrollTop=Math.max(0,Number(saved.report)||0);reportBody.scrollLeft=Math.max(0,Number(saved.report_left)||0);}
      ['loops-queue','loops-results'].forEach(function(panel,index){var table=document.querySelector('#'+panel+'-table .loop-table-scroll');if(table){var value=(saved.tables||[])[index]||{};table.scrollLeft=Math.max(0,Number(value.left)||0);table.scrollTop=Math.max(0,Number(value.top)||0);}});
      var main=document.getElementById('panel-'+state.panel)||document.getElementById('main-content');if(main)main.scrollTop=Math.max(0,Number(saved.main)||0);
    } catch (_) {}
  }
  function leaveForBacktest(url,back) {
    saveLoopScroll();
    // Only navigation metadata; no Loop records, configs, credentials or result data.
    try { sessionStorage.setItem('pbgui.loop.handoff',JSON.stringify({from:location.href,to:url.href,back:back.href,length:history.length,created:Date.now()})); } catch (_) {}
    location.assign(url.href);
  }
  function cancelResultTarget() {
    if(resultsFlight)resultsFlight.controller.abort();resultsFlight=null;resultsGeneration++;
    document.querySelectorAll('[data-loop-result]').forEach(function(node){node.disabled=false;node.textContent='Results';node.removeAttribute('aria-busy');});
  }
  function cancelLoopReads(keepOptions) {
    clearTimeout(studyTimer);studyTimer=null;studyGeneration++;if(studyRequest)studyRequest.abort();studyRequest=null;
    detailQueue=[];
    detailFlights.forEach(function(flight){flight.controller.abort();});
    auxiliaryFlights.forEach(function(flight){flight.controller.abort();});auxiliaryFlights.clear();
    auxiliaryBlocked.clear();
    readRequests.forEach(function(path,controller){if(!keepOptions||!path.startsWith('/options')){controller.abort();readRequests.delete(controller);}});
    cancelResultTarget();
    cancelRentalRead();
  }
  var watchGeneration = 0, stopped = false, listSignature = '', detailSignature = '', renderedLoop = '';
  var expandedEvidence = new Map();
  var starting = false, formEdited = false, setupGeneration = 0, listGeneration = 0, optionsReady, gpuRequest, sourceRequest, defaultsRequest;
  var jevEnabled=true;
  var uiError = '', uiErrorPanel = 'loops-config', definitions = [], editingName = '', editingRevision = null, editingQueue = '';
  var pollError = '', pollErrorPanel = 'loops-config', definitionsLoaded = false;
  var editorSource = null, sourceDefaults = null, sourceDigest = null, editorVisible = false, editorLoading = false, editorGeneration = 0, queueing = false;
  var selectedDefinitions = new Set(), selectedRuns = new Set(), expanded = new Set();
  var logGeneration=0, logOpening=false, logRun='', logOperation='';
  var rentalSnapshots=new Map(), rentalBusy=false;
  var studyTimer=null,studyRequest=null,studyGeneration=0;
  var rentalBudgetKey='', rentalBillingKey='', rentalBillingChecked=0, rentalBillingGeneration=0, rentalBillingRequest=null;
  var workflow = savedWorkflow();
  var knowledgeEntries=[], knowledgeLoaded=false, knowledgeError='', knowledgeSignature='';
  var recoveryDrafts=new Map(Object.entries(workflow.recovery_drafts||{}).filter(function(pair){return /^[a-f0-9]{32}$/.test(pair[0])&&pair[1]&&typeof pair[1]==='object';}));
  var recoveryActions=new Map();
  function saveRecoveryDraft(id,values){
    var allowed=['historical_advice','ai_decision_token_limit','ai_decision_usd_limit','decision_timeout_seconds','model_call_timeout_seconds'],safe={};
    allowed.forEach(function(key){if(Object.prototype.hasOwnProperty.call(values,key))safe[key]=values[key];});
    var work=recoveryActions.get(id);if(work&&!work.pending){work.preview=null;work.message='AI limits changed. Prepare a new preview.';work.error=false;updateRecoveryFeedback(id);}
    recoveryDrafts.set(id,safe);workflow.recovery_drafts=Object.fromEntries(Array.from(recoveryDrafts.entries()).slice(-20));persistWorkflow();
  }
  function savedWorkflow() { try { return JSON.parse(localStorage.getItem('pbgui.pb' + (/\/optimize-v9(?:\/|$)/.test(location.pathname) ? '9' : '8') + '.loops.workflow') || '{}') || {}; } catch (_) { return {}; } }
  function persistWorkflow() {
    workflow.selected = selected; workflow.config_selection = Array.from(selectedDefinitions); workflow.run_selection = Array.from(selectedRuns); workflow.expanded = Array.from(expanded);
    try { localStorage.setItem('pbgui.pb' + (/\/optimize-v9(?:\/|$)/.test(location.pathname) ? '9' : '8') + '.loops.workflow', JSON.stringify(workflow)); } catch (_) {}
  }
  function isLoopPanel() { return window.state && ['loops-config','loops-queue','loops-results','loops-knowledge','loops-instructions'].includes(state.panel); }
  function saveDraft() {
    if (!editorVisible) return;
    var settings = body(); delete settings.authorization;
    workflow.draft = {name:byId('name').value,settings:settings,source:editorSource,defaults:sourceDefaults,digest:sourceDigest,editing_name:editingName,revision:editingRevision,queue_id:editingQueue}; persistWorkflow();
  }

  function savedNavigation() {
    try { var value = JSON.parse(localStorage.getItem('pbgui.pb' + (/\/optimize-v9(?:\/|$)/.test(location.pathname) ? '9' : '8') + '.loops.setup') || '{}'); return value && typeof value === 'object' ? value : {}; }
    catch (_) { return {}; }
  }
  function saveNavigation() {
    try { localStorage.setItem('pbgui.pb' + (/\/optimize-v9(?:\/|$)/.test(location.pathname) ? '9' : '8') + '.loops.setup', JSON.stringify({config_name: byId('config').value, execution: byId('execution').value})); }
    catch (_) {}
  }
  function executionAvailable() {
    var input = byId('execution'), option = Array.from(input.options).find(function (item) { return item.value === input.value; });
    return Boolean(option && !option.disabled && (input.value !== 'gpu' || options.gpu_available));
  }
  function syncStart() { byId('start').disabled = starting || editorLoading || !byId('config').value || !executionAvailable(); if (byId('save')) byId('save').disabled = starting || editorLoading || !byId('config').value; }
  function syncDirection() { var both = byId('direction').value === 'both'; byId('long').disabled = byId('short').disabled = !both; byId('position-split').hidden = !both; }
  async function loadSettings(row) {
    var token = ++setupGeneration;
    await ensureOptions();
    if (token !== setupGeneration) return false;
    var settings = row.settings, goals = settings.goals;jevEnabled=settings.jev_enabled!==false;
    if (!Array.from(byId('config').options).some(function(item){return item.value===settings.config_name;})) { var option = element('option',settings.config_name + ' · snapshot'); option.value=settings.config_name; byId('config').appendChild(option); }
    byId('config').value = settings.config_name;
    if (editorSource && sourceDefaults) {
      options.config_defaults = sourceDefaults;
      byId('execution').querySelector('[value="vast"]').disabled=!options.vast_connected;
      resetGpuCheck();
    } else if (!await loadOptions()) return false;
    if (token !== setupGeneration) return false;
    byId('execution').value = settings.execution;
    byId('direction').value = goals.direction || 'config';
    byId('hsl-mode').value = settings.hsl_mode || 'auto';
    byId('historical-advice').checked=settings.historical_advice!==false;
    byId('research-mode').value=settings.research_mode||'adaptive';
    [['study-combinations','study_combination_trials',3],['study-finalists','study_finalists',2],['study-repetitions','study_repetitions',3]].forEach(function(pair){byId(pair[0]).value=settings[pair[1]]==null?pair[2]:settings[pair[1]];});
    byId('startup-replace').checked=settings.auto_startup_replacement===true;
    byId('startup-limit').value=settings.startup_replacement_limit==null?5:settings.startup_replacement_limit;
    [['ai-token-limit','ai_decision_token_limit'],['ai-usd-limit','ai_decision_usd_limit'],['ai-decision-time','decision_timeout_seconds'],['ai-call-time','model_call_timeout_seconds']].forEach(function(pair){byId(pair[0]).value=settings[pair[1]]==null?'':settings[pair[1]];});
    byId('ai-confirm').checked=settings.ai_budget_confirmed===true;
    byId('coins').value = (goals.coins || []).join(', ');
    byId('positions').value = goals.positions == null ? '' : goals.positions;
    byId('max-twe').value = goals.max_twe == null ? '' : goals.max_twe;
    ['long','short'].forEach(function (side) { byId(side).value = (goals.positions_by_side || {})[side] == null ? '' : goals.positions_by_side[side]; });
    byId('scenario').checked = Boolean(settings.scenario_enabled);
    byId('strategy').checked = Boolean(settings.strategy_enabled);
    ['gain','drawdown','uptrend','consistency','trades','robustness'].forEach(function (goal) {
      byId(goal).checked = (goals.presets || []).includes(goal);
      byId(goal + '-target').value = (goals.targets || {})[goal] == null ? '' : goals.targets[goal];
      byId(goal + '-target').disabled = !byId(goal).checked;
    });
    byId('goals').value = goals.text || '';
    [['rounds','max_rounds'],['runs','max_runs'],['hours','hours'],['parallel','parallel'],['patience','patience'],['validations','max_validations']].forEach(function (pair) { byId(pair[0]).value = settings[pair[1]] == null ? '' : settings[pair[1]]; });
    byId('run-mode').value = settings.run_limit_mode || 'config';
    ['iters','proxy','hours'].forEach(function (name) { if (settings['run_' + name] != null) byId('run-' + name).value = settings['run_' + name]; });
    hoursEdited = true;
    executionSummary();
    var shortened = Number(byId('hours').value) > Number(byId('hours').max);
    if (shortened) byId('hours').value = byId('hours').max;
    if (settings.execution === 'vast' && options.vast) byId('parallel').value = Math.min(settings.parallel, options.vast.max_rentals);
    if (byId('run-mode').value === 'hours' && Number(byId('run-hours').value) > Number(byId('hours').value)) byId('run-hours').value = byId('hours').value;
    syncDirection(); syncRunLimit(); showConfigValues(); syncStart(); saveNavigation();
    formEdited = false; uiError = '';
    byId('setup-source').textContent = 'Source: ' + settings.config_name + (shortened ? ' · duration reduced to current rental limit' : '');
    if (settings.execution === 'gpu') checkGpu();
    else if (!executionAvailable()) {
      uiErrorPanel='loops-config';
      uiError='The saved execution target is unavailable. Connect Vast.ai or choose an available execution target before queueing.';
    }
    return true;
  }
  function defaultSettings(name, execution) {
    return {config_name:name,execution:execution || 'cpu',auto_startup_replacement:false,startup_replacement_limit:5,scenario_enabled:false,strategy_enabled:false,hsl_mode:'auto',goals:{coins:[],direction:'config',positions:null,max_twe:null,positions_by_side:{},presets:['gain','drawdown','uptrend'],targets:{},text:''},run_limit_mode:'config',run_iters:null,run_proxy:null,run_hours:null,max_runs:10,hours:options.vast ? options.vast.hours : 24,parallel:1,max_validations:30,patience:3};
  }
  function editorLocation() {
    var url=new URL(location.href); if(editorVisible)url.searchParams.set('loop_edit',byId('name').value || 'new');else url.searchParams.delete('loop_edit');history.replaceState(null,'',url);
  }
  function beginOpening() {
    editorGeneration++;setupGeneration++;optionsGeneration++;
    if(sourceRequest)sourceRequest.abort();
    if(defaultsRequest)defaultsRequest.abort();
    resetGpuCheck();
    editorLoading=true;editorVisible=false;uiError='';
    syncContext();syncStart();showMessages();
    return editorGeneration;
  }
  function finishOpening() {
    if(sourceRequest)sourceRequest.abort();
    sourceRequest=null;editorLoading=false;syncStart();syncContext();showMessages();
  }
  async function openDefinition(row, duplicate) {
    row=row&&definitions.find(function(item){return item.name===row.name;});if(!row)return;
    var token=beginOpening(), navigation=state.navigationSeq;
    try {
    closeReport(); editorSource={kind:'definition',id:row.name}; sourceDefaults=row.config_defaults;sourceDigest=row.bundle_digest || null;
    editingName=duplicate?'':row.name; editingRevision=duplicate?null:row.revision; editingQueue='';
    byId('name').value=duplicate?row.name+'_copy':row.name;
    var loaded=await loadSettings({settings:row.settings});if(!loaded||token!==editorGeneration||navigation!==state.navigationSeq)return;showEditor();saveDraft();
    } catch(exc) {
      if(token===editorGeneration && navigation===state.navigationSeq) throw exc;
    } finally {if(token===editorGeneration)finishOpening();}
  }
  function showEditor(activate) {
    editorVisible=true; byId('form').hidden=false; byId('config-list').hidden=true;
    byId('config').disabled=false;if(activate!==false)selectPanel('loops-config'); editorLocation(); renderWorkflow();scheduleStudyPreview();
  }
  async function newDefinition() {
    var token=beginOpening(), navigation=state.navigationSeq;
    try {
    await ensureOptions();if(token!==editorGeneration||navigation!==state.navigationSeq)return;closeReport();editingName='';editingRevision=null;editingQueue='';editorSource=null;sourceDefaults=null;sourceDigest=null;if(!options.configs.includes(byId('config').value))byId('config').value=options.configs[0]||'';
    byId('name').value='';var loaded=await loadSettings({settings:defaultSettings(byId('config').value || options.config_name)});if(!loaded||token!==editorGeneration||navigation!==state.navigationSeq)return;showEditor();saveDraft();byId('name').focus();
    } catch(exc) {
      if(token===editorGeneration && navigation===state.navigationSeq) throw exc;
    } finally {if(token===editorGeneration)finishOpening();}
  }
  async function createFromSource(source) {
    var token=beginOpening(), navigation=state.navigationSeq;
    try {
    var controller = sourceRequest = new AbortController();
    var results = await Promise.all([ensureOptions(), editorRead('/sources',source,controller.signal,'starting snapshot')]);
    if(token!==editorGeneration||navigation!==state.navigationSeq)return;
    var draft = results[1];
    closeReport();editorSource=source;sourceDefaults=draft.config_defaults;sourceDigest=draft.bundle_digest || null;editingName='';editingRevision=null;editingQueue='';
    byId('name').value=draft.config_name+'_ai_loop';var values=draft.settings || defaultSettings(draft.config_name,draft.execution);if(!draft.settings)values.hours='';var loaded=await loadSettings({settings:values});if(!loaded||token!==editorGeneration||navigation!==state.navigationSeq)return;showEditor();saveDraft();byId('name').focus();return true;
    } catch(exc) {
      if(token===editorGeneration && navigation===state.navigationSeq) throw exc;
    } finally {if(token===editorGeneration)finishOpening();}
  }
  async function editRun(row) {
    if(!await createFromSource({kind:'run',id:row.id}))return;
    var definition=definitions.find(function(item){return item.name===row.definition_name;});
    byId('name').value=row.name || row.settings.config_name;
    editingName=definition?definition.name:(row.name||row.settings.config_name); editingRevision=definition?definition.revision:null;
    editingQueue=row.status==='queued'?row.id:''; saveDraft();editorLocation();
  }
  function knownDefinitions(names) {
    return names.length>0&&names.every(function(name){return definitions.some(function(row){return row.name===name;});});
  }
  var queueFeedback=null,queueFeedbackTimer=null,queueFeedbackExpiry=null;
  function setQueueFeedback(text,pending) {
    clearInterval(queueFeedbackTimer);queueFeedbackTimer=null;
    clearTimeout(queueFeedbackExpiry);queueFeedbackExpiry=null;
    queueFeedback=text?{text:text,pending:pending,started:pending&&queueFeedback&&queueFeedback.pending?queueFeedback.started:performance.now()}:null;
    showMessages();
    if(pending&&!stopped)queueFeedbackTimer=setInterval(showMessages,1000);
    else if(text&&!stopped)queueFeedbackExpiry=setTimeout(function(){queueFeedbackExpiry=null;queueFeedback=null;showMessages();},5000);
  }
  async function queueDefinitions(names) {
    if(queueing||!knownDefinitions(names))return;queueing=true;var navigation=state.navigationSeq,selection=selected,created=[];uiError='';setQueueFeedback('Checking selected AI model…',true);syncContext();
    try {
    if(!window.PBGuiAI || !PBGuiAI.ensureSelection)throw new Error('PBGui AI is still loading. Try again shortly.');
    var ai=await PBGuiAI.ensureSelection();
    for(var name of names) { setQueueFeedback('Validating and preparing loop '+(created.length+1)+'/'+names.length+'…',true);var row=await request('/configs/'+encodeURIComponent(name)+'/queue',Object.assign({authorization:true},ai)); created.push(row); }
    setQueueFeedback('Queued '+created.length+(created.length===1?' loop.':' loops.')+' Select a queued loop and choose Start Selected.',false);
    if(navigation===state.navigationSeq && selection===selected && created.length){selected=created[created.length-1].id;selectedRuns=new Set(created.map(function(row){expanded.add(row.id);return row.id;}));persistWorkflow();var url=new URL(location.href);url.searchParams.set('loop_id',selected);history.replaceState(null,'',url);selectPanel('loops-queue');}await poll();
    } catch(exc){setQueueFeedback('',false);if(created.length)exc.message=created.length+'/'+names.length+' loops queued. '+exc.message;throw exc;
    } finally{clearInterval(queueFeedbackTimer);queueFeedbackTimer=null;queueing=false;syncContext();}
  }
  async function saveDefinition(andQueue) {
    if(starting || editorLoading || !editorVisible || !byId('config').value || (andQueue && !executionAvailable()))return; starting=true;syncStart();uiError='';
    try {
      if(!byId('form').reportValidity())return;
      var name=byId('name').value.trim(), settings=body();delete settings.authorization;
      var saved=await request('/configs/'+encodeURIComponent(name),{settings:settings,source:editorSource || {kind:'config',id:settings.config_name},revision:name===editingName?editingRevision:null,queue_id:name===editingName && editingQueue?editingQueue:null,source_digest:sourceDigest},'PUT');
      definitions=[saved].concat(definitions.filter(function(row){return row.name!==saved.name;}));
      editingName=saved.name;editingRevision=saved.revision;editorSource={kind:'definition',id:saved.name};sourceDefaults=saved.config_defaults;sourceDigest=saved.bundle_digest || null;
      resetGpuCheck();selectedDefinitions=new Set([saved.name]); formEdited=false;editorVisible=false;workflow.draft=null;persistWorkflow();editorLocation();
      if(andQueue)await queueDefinitions([saved.name]);else{byId('form').hidden=true;byId('config-list').hidden=false;renderWorkflow();}
    } catch(exc){error(exc);} finally{starting=false;syncStart();renderWorkflow();}
  }
  async function deleteDefinitions() {
    var names=Array.from(selectedDefinitions);if(!definitionsLoaded||!knownDefinitions(names))return;
    var accepted=await PBGuiDialogs.confirm({title:'Delete loop configurations',message:'Delete '+names.length+' selected configuration(s)? Run history will be retained.',confirmText:'Delete',danger:true});if(!accepted||!knownDefinitions(names))return;
    for(var name of names)await request('/configs/'+encodeURIComponent(name),null,'DELETE');selectedDefinitions.clear();await poll();
  }
  function forgetRun(id) {
    if(logRun===id || new URL(location.href).searchParams.get('loop_log_run')===id){clearNativeLog();if(typeof closeLogPanel==='function')closeLogPanel();}
    selectedRuns.delete(id);
    expanded.forEach(function(key){if(key===id || key.startsWith(id+':'))expanded.delete(key);});
    if(workflow.focus===id || String(workflow.focus||'').startsWith(id+':'))workflow.focus='';
    if(selected===id){closeReport();selected='';var url=new URL(location.href);if(url.searchParams.get('loop_id')===id){url.searchParams.delete('loop_id');history.replaceState(null,'',url);}}
    persistWorkflow();
  }
  async function deleteRuns(kind) {
    var targets=rows.filter(function(row){return selectedRuns.has(row.id) && (kind==='results'?row.ended:!row.ended);});
    if(!targets.length || targets.some(function(row){return !row.deletable;}))return;
    var accepted=await PBGuiDialogs.confirm({title:'Delete loop runs',message:'Delete '+targets.length+' selected loop run(s) and their round history? Saved configurations and learned findings will be retained.',confirmText:'Delete',danger:true});
    if(!accepted)return;
    try {
      for(var row of targets){await request('/'+row.id,null,'DELETE');generation++;rows=rows.filter(function(item){return item.id!==row.id;});forgetRun(row.id);render();}
      uiError='';
    } finally {await poll();}
  }
  function byId(id) { return document.getElementById('loop-' + id); }
  function element(tag, text, cls) { var node = document.createElement(tag); if (text !== undefined) node.textContent = text; if (cls) node.className = cls; return node; }
  async function request(path, body, method, options) {
    options=options||{};
    var controller=new AbortController(),external=options.signal,timeout=options.timeout||(/\/log-target\?/.test(path)?10000:15000),expired=false;
    function abort(){controller.abort();}
    if((body||method&&method!=='GET')&&!options.readOnly)timeout=0;
    if(external){if(external.aborted)abort();else external.addEventListener('abort',abort,{once:true});}
    var timeoutId=timeout?setTimeout(function(){expired=true;controller.abort();},timeout):null;
    if(options.readOnly||!body&&(!method||method==='GET'))readRequests.set(controller,path);
    try {
      var response = await fetch(base + path, {signal:controller.signal,credentials: 'same-origin', cache: 'no-store', headers: body ? {'Content-Type': 'application/json'} : {}, method: method || (body ? 'POST' : 'GET'), body: body ? JSON.stringify(body) : undefined});
      var data;
      try {data=await response.json();}
      catch(parseError) {
        if(response.ok || controller.signal.aborted)throw parseError;
        data={detail:'Loop request failed (HTTP '+response.status+')'};
      }
      if (!response.ok) {
        if(response.status===401){stopped=true;clearTimeout(timer);clearInterval(queueFeedbackTimer);queueFeedbackTimer=null;clearTimeout(queueFeedbackExpiry);queueFeedbackExpiry=null;watchGeneration++;generation++;cancelLoopReads();}
        var failure=new Error(typeof data.detail === 'string' ? data.detail : Array.isArray(data.detail) ? data.detail.map(function(item){return item.msg;}).join('; ') : data.detail && data.detail.message ? data.detail.message : 'Loop request failed');failure.status=response.status;failure.transient=[502,503,504].includes(response.status);throw failure;
      }
      return data;
    } catch(exc) {if(expired){var failure=new Error('Loop request timed out. Please try again.');failure.timedOut=true;failure.transient=true;throw failure;}if(exc instanceof TypeError)exc.transient=true;throw exc;}
    finally {clearTimeout(timeoutId);readRequests.delete(controller);if(external)external.removeEventListener('abort',abort);}
  }
  function showMessages(){
    var pending=queueFeedback&&queueFeedback.pending,elapsed=pending?Math.floor((performance.now()-queueFeedback.started)/1000):0;
    [byId('message'),document.getElementById('loops-queue-message'),document.getElementById('loops-results-message'),document.getElementById('loops-knowledge-message')].forEach(function(node){if(node){var panel=node===byId('message')?'loops-config':node.id.replace('-message',''),failure=(panel===uiErrorPanel?uiError:'')||(panel===pollErrorPanel?pollError:''),feedback=queueFeedback&&['loops-config','loops-queue'].includes(panel)?queueFeedback.text+(pending?' · '+elapsed+'s':''):'';node.textContent=failure||feedback||(editorLoading && panel===state.panel?'Opening AI Loop…':'');node.className=failure?'loop-error':'muted-line';node.setAttribute('role',failure?'alert':'status');node.setAttribute('aria-live','polite');}});
    var control=byId('queue-config');if(control){control.textContent=pending?'Preparing… '+elapsed+'s':'Queue Selected';control.setAttribute('aria-busy',pending?'true':'false');}
  }
  function error(exc) { if(exc.name==='AbortError')return;uiErrorPanel=(window.state && state.panel)||'loops-config';uiError=exc.message || String(exc);showMessages(); }
  function clearNativeLog() {
    logGeneration++;logOpening=false;logRun='';logOperation='';
    var url=new URL(location.href);url.searchParams.delete('loop_log');url.searchParams.delete('loop_log_run');history.replaceState(null,'',url);
    if(reportSuspended){reportSuspended=false;reportSignature='';if(isLoopPanel())updateReport();}
  }
  async function openNativeLog(run,job,restore) {
    if(!job || !job.log_available)return;
    if(restore && job.kind==='optimizer' && run.settings.execution==='vast' && (!window.PBGuiVast || !PBGuiVast.openJobLog))return;
    if(!restore)select(run.id);
    var token=++logGeneration,navigation=state.navigationSeq,selection=selected,reportLocation=[reportView,reportRound,reportTab].join(':');logOpening=true;
    function current(){return !stopped && token===logGeneration && navigation===state.navigationSeq && selection===selected && reportLocation===[reportView,reportRound,reportTab].join(':');}
    try {
      var target=await request('/'+run.id+'/log-target?operation='+encodeURIComponent(job.operation));
      if(!current())return;
      if(reportView&&reportOverlay){reportSuspended=true;reportOverlay.classList.remove('is-open');reportOverlay.setAttribute('aria-hidden','true');}
      if(target.cloud){if(!window.PBGuiVast || !PBGuiVast.openJobLog)throw new Error('Vast.ai log controls are still loading. Try again shortly.');if(!await PBGuiVast.openJobLog(target.id,current)){if(current())clearNativeLog();return;}}
      else if(target.kind && target.kind!=='optimizer')openLogPanel(target.id,target.name,{backtest:true});
      else openLogPanel(target.id,target.name);
      if(!current())return;
      logRun=run.id;logOperation=job.operation;uiError='';showMessages();
      var url=new URL(location.href);url.searchParams.set('loop_log_run',run.id);url.searchParams.set('loop_log',job.operation);history.replaceState(null,'',url);
    } catch(exc){if(current()){clearNativeLog();error(exc);}} finally{if(token===logGeneration)logOpening=false;}
  }
  function nativeLogButton(cell,run,jobs) {
    var available=jobs.filter(function(job){return job.log_available;});
    var active=available.filter(function(job){return ['queued','preparing','provisioning','uploading','running','collecting','stopping'].includes(job.status);});
    var target=active.length===1?active[0]:available.length===1?available[0]:null;
    var log=button(cell,'Log',function(){if(target)openNativeLog(run,target,false);});log.className='act-btn loop-open';log.disabled=!target;
    log.title=target?'Open this job’s native log.':available.length>1?'Expand the round to choose a job.':'Available after the native job is created.';
  }
  async function restoreNativeLog() {
    var url=new URL(location.href),id=url.searchParams.get('loop_log_run'),operation=url.searchParams.get('loop_log');
    if(!operation || logOpening || logOperation)return;
    var run=rows.find(function(row){return row.id===id;}),job=run && run.jobs.concat(run.observer_jobs||[]).find(function(job){return job.operation===operation && job.log_available;});
    if(run&&run.summary_only)return;
    if(!job){clearNativeLog();error(new Error('The selected optimizer log is no longer available.'));return;}
    await openNativeLog(run,job,true);
  }
  function field(form, id, label, type, value, extra, span) {
    var wrap = element('div', undefined, 'form-group loop-field span-' + (span || 2));
    var caption = element('label', label); caption.htmlFor = 'loop-' + id;
    var input = element(type === 'select' ? 'select' : type === 'textarea' ? 'textarea' : 'input'); input.id = 'loop-' + id;
    if (input.tagName === 'INPUT') input.type = type;
    if (value !== undefined) input.value = value;
    Object.keys(extra || {}).forEach(function (key) { input.setAttribute(key, extra[key]); });
    if (type === 'checkbox') {
      wrap.classList.add('loop-toggle');
      var line = element('div', undefined, 'chk-row'); line.appendChild(input); line.appendChild(caption); wrap.appendChild(line);
    } else { wrap.appendChild(caption); wrap.appendChild(input); }
    form.appendChild(wrap); return input;
  }
  function section(form, title) {
    var container = element('section', undefined, 'loop-section');
    container.appendChild(element('h3', title, 'section-title')); form.appendChild(container); return container;
  }
  function grid(parent) { var row = element('div', undefined, 'form-row cols-8 loop-grid'); parent.appendChild(row); return row; }
  function executionSummary() {
    syncStudyControls();
    var cloud=byId('execution').value==='vast',startup=byId('startup-replace'),startupLimit=byId('startup-limit');
    if(startup){startup.closest('.form-group').hidden=!cloud;startup.disabled=!cloud;startupLimit.closest('.form-group').hidden=!cloud;startupLimit.disabled=!cloud||!startup.checked;}
    var patience=byId('patience'),research=['gpu','vast'].includes(byId('execution').value);
    if(patience){patience.disabled=research;patience.closest('.form-group').querySelector('label').textContent=research?'Cycles without improvement · CPU only':'Cycles without improvement';}
    if (!options.vast) return;
    var target = byId('execution').value, hours = byId('hours');
    hours.max = target === 'vast' ? options.vast.hours : 168;
    if (!hoursEdited) hours.value = options.vast.hours;
    syncRunLimit();
    byId('resources').textContent = target === 'vast' ? (options.vast.gpu_name || 'Matching GPU') + ' · $' + options.vast.budget + ' per rental · up to ' + options.vast.max_rentals + ' GPUs · ' + options.vast.hours + ' h maximum'
      : target === 'gpu' ? (options.gpu_available ? 'Compatible local GPU' : options.gpu_reason) : '';
  }
  function syncStudyControls() {
    var mode=byId('research-mode');if(!mode)return;
    var supported=!!options.scoring_study_supported&&optimizeEditorAdapter.isV9,active=supported&&mode.value==='scoring_study';
    mode.closest('.form-group').hidden=!supported;mode.options[1].disabled=byId('execution').value==='cpu';
    byId('study-controls').hidden=!active;byId('study-preview').hidden=!active;
    ['study-combinations','study-finalists','study-repetitions'].forEach(function(key){byId(key).disabled=!active;});
    scheduleStudyPreview();
  }
  function renderStudy(parent,study,preview) {
    if(!study){parent.appendChild(element('p','No scoring study is available.','muted-line'));return;}
    parent.appendChild(element('p',(preview?'Plan: ':'')+study.completed_trials+'/'+study.required_trials+' experiments · '+study.stage+(study.skipped_trials?' · '+study.skipped_trials+' without qualified finalists':'')+(preview?' · CPU allowance required: '+study.required_validations:''),'muted-line'));
    if(study.incomplete_reason)parent.appendChild(element('p',study.incomplete_reason,'loop-error'));
    if(preview&&!study.fits_allowance)parent.appendChild(element('p','Increase maximum rounds/attempts and CPU validations to cover this plan.','loop-error'));
    reportTable(parent,['Experiment','Phase','Status','Scoring'],(study.experiments||[]).map(function(row){return [row.id,row.stage,row.status,(row.scoring||[]).map(function(s){return s.metric+' '+s.goal+' ('+s.reducer+')';}).join(' + ')||'Chosen after coverage'];}));
    if((study.excluded_metrics||[]).length)reportTable(parent,['Excluded metric','Reason'],study.excluded_metrics.map(function(row){return [row.metric,row.reason];}));
    if(!preview&&(study.confirmation_groups||[]).length){
      parent.appendChild(element('h4','Common CPU training comparison'));
      reportTable(parent,['Settings group','Trials','Successful trials','Qualified / validated','Qualified trial means','Coverage'],study.confirmation_groups.map(function(g){return [g.id.slice(0,12),g.trial_count,g.successful_trials==null?'Unavailable':g.successful_trials+' / '+g.trial_count,g.qualified_count+' / '+g.validated_count,(g.distribution||[]).map(function(d,i){return ((study.criteria||[])[i]||{}).metric+': '+numeric(d.mean)+' ['+numeric(d.min)+'–'+numeric(d.max)+']';}).join('; '),g.measurement_coverage==null?'Unavailable':numeric(g.measurement_coverage)];}));
    }
  }
  function confirmationControls(parent,row,key) {
    var form=element('div');form.dataset.continuationKey=key;parent.appendChild(form);
    form.appendChild(element('h4','Further confirmation runs'));
    var choices=row.scoring_study.confirmation_options||[],saved=(workflow.confirmations||{})[row.id]||{},chosen=new Set((saved.operations||[]).filter(function(op){return choices.some(function(c){return c.operation===op;});}));
    var table=reportTable(form,['Scoring settings','Existing trials','Source round'],choices.map(function(c){return [c.scoring.map(function(s){return s.metric+' '+s.goal+' ('+s.reducer+')';}).join(' + '),c.existing_trials,c.source_round==null?'Historical':c.source_round+1];}));
    var inputs=element('div',undefined,'form-row cols-8 loop-grid');form.appendChild(inputs);
    var total=field(inputs,'confirm-total','Total runs per setting','number',saved.total||3,{min:2,max:20,step:1},2);
    var hours=field(inputs,'confirm-hours','New loop hours','number',saved.hours||'',{min:.1,max:168,step:'any'},2);
    var budget=field(inputs,'confirm-budget','New total rental budget USD','number',saved.budget||'',{min:.1,max:1000,step:'any'},2);
    budget.closest('.form-group').hidden=row.settings.execution!=='vast';
    var attempts=field(inputs,'confirm-attempts','Maximum attempts · optional','number',saved.attempts||'',{min:1,max:200,step:1},2);
    var validations=field(inputs,'confirm-validations','CPU checks · optional','number',saved.validations||'',{min:1,max:1000,step:1},2);
    var status=element('p','','muted-line');form.appendChild(status);
    function persist(){var entries=Object.entries(workflow.confirmations||{}).filter(function(p){return p[0]!==row.id;}).slice(-15);entries.push([row.id,{operations:Array.from(chosen),total:total.value,hours:hours.value,budget:budget.value,attempts:attempts.value,validations:validations.value}]);workflow.confirmations=Object.fromEntries(entries);persistWorkflow();paint();}
    function paint(){var n=choices.filter(function(c){return chosen.has(c.operation);}).reduce(function(sum,c){return sum+Math.max(0,Number(total.value)-c.existing_trials);},0);status.textContent=chosen.size+' settings · '+n+' additional runs · '+(n?1+4*n:0)+' CPU checks required';queue.disabled=continuing||!n||!hours.value||(row.settings.execution==='vast'&&!budget.value);}
    var queue=button(form,'Review & queue confirmations',async function(){
      if(continuing)return;continuing=true;queue.disabled=true;var navigation=state.navigationSeq;
      function current(){return form.isConnected&&reportOverlay.classList.contains('is-open')&&navigation===state.navigationSeq;}
      try {
        status.textContent='Verifying source data and historical trials…';
        var payload={operations:Array.from(chosen),total_trials:Number(total.value),hours:Number(hours.value),selection:await PBGuiAI.ensureSelection()};
        if(row.settings.execution==='vast')payload.total_rental_budget_usd=Number(budget.value);
        if(attempts.value)payload.max_attempts=Number(attempts.value);
        if(validations.value)payload.max_validations=Number(validations.value);
        var preview=await request('/'+row.id+'/confirmation-preview',payload,null,{readOnly:true,timeout:180000});if(!current())return;
        var accepted=await PBGuiDialogs.confirm({title:'Queue confirmation runs?',message:preview.additional_trials+' new runs; '+preview.required_validations+' CPU checks including a fresh baseline. '+preview.selected_settings.map(function(s){return s.existing_trials+' historical trials credited';}).join('; ')+'. New total rental budget: '+(preview.settings.max_total_rental_budget_usd==null?'Local GPU':'$'+preview.settings.max_total_rental_budget_usd)+'. Source study and its results remain unchanged. Start Selected is separate.',confirmText:'Queue confirmations'});
        if(!accepted||!current())return;
        payload.authorization=true;payload.preview_digest=preview.preview_digest;status.textContent='Queueing reviewed confirmations…';
        var child=await request('/'+row.id+'/confirmations',payload);
        if(current()){closeReport();selected=child.id;selectedRuns=new Set([child.id]);expanded.add(child.id);persistWorkflow();var url=new URL(location.href);url.searchParams.set('loop_id',child.id);history.replaceState(null,'',url);selectPanel('loops-queue');}
        await poll();
      } catch(exc){if(current()){status.className='loop-error';status.textContent=exc.message;}error(exc);}
      finally{continuing=false;if(form.isConnected)paint();}
    });queue.dataset.continuationAction='';
    Array.from(table.tBodies[0].rows).forEach(function(tr,i){var option=choices[Number(tr.dataset.reportIndex)];tr.dataset.selection=option.operation;tableSelection(tr,option.operation,function(){return chosen;},function(){},persist,true);});
    [total,hours,budget,attempts,validations].forEach(function(input){input.addEventListener('input',persist);});paint();
  }
  function scheduleStudyPreview() {
    clearTimeout(studyTimer);studyTimer=null;var token=++studyGeneration;
    if(studyRequest)studyRequest.abort();studyRequest=null;
    var host=byId('study-preview'),mode=byId('research-mode');
    if(!host||!mode||!editorVisible||!options.scoring_study_supported||mode.value!=='scoring_study')return;
    studyTimer=setTimeout(async function(){
      studyTimer=null;var controller=new AbortController();studyRequest=controller;
      host.replaceChildren(element('p','Preparing experiment plan…','muted-line'));
      try {
        var settings=body();delete settings.authorization;
        var result=await request('/study-preview',{settings:settings,source:editorSource||{kind:'config',id:settings.config_name},source_digest:sourceDigest},'POST',{readOnly:true,signal:controller.signal,timeout:60000});
        if(token!==studyGeneration||!editorVisible)return;
        host.replaceChildren();renderStudy(host,result.study,true);
      } catch(exc){if(token===studyGeneration&&!controller.signal.aborted)host.replaceChildren(element('p',exc.message,'loop-error'));}
      finally {if(token===studyGeneration)studyRequest=null;}
    },350);
  }
  function choices(input, values, previous) {
    input.replaceChildren(); values.forEach(function (row) { var option = element('option', row.label || row.id); option.value = row.id; option.disabled = Boolean(row.disabled); input.appendChild(option); });
    if (Array.from(input.options).some(function (row) { return row.value === previous; })) input.value = previous;
  }
  function showConfigValues() {
    var values = options.config_defaults;
    var direction = byId('direction').querySelector('option[value="config"]');
    var mode = byId('run-mode').querySelector('option[value="config"]');
    function range(value) { if (!value) return 'unavailable'; return value[0] === value[1] ? String(value[0]) : value[0] + '–' + value[1]; }
    function coinList(value) { return Array.isArray(value) ? (value.length ? value.join(', ') : 'no explicit list') : String(value || 'no explicit list'); }
    function hint(id, text) {
      var input = byId(id), node = byId(id + '-config');
      if (!node) { node = element('div', '', 'loop-config-value'); node.id = 'loop-' + id + '-config'; input.parentNode.appendChild(node); }
      node.textContent = text;
      node.hidden = input.value.trim() !== '';
    }
    if (!values) {
      direction.textContent = mode.textContent = 'Use config · unavailable';
      hint('coins', 'Config coins unavailable'); hint('positions', 'Config positions unavailable');
      return;
    }
    direction.textContent = 'Use config · ' + ({long:'Long', short:'Short', both:'Long and short', disabled:'both disabled'}[values.direction] || 'unavailable');
    mode.textContent = 'Use config · ' + (values.iters == null ? 'iterations unavailable' : Number(values.iters).toLocaleString() + ' iters');
    var sides = ['long', 'short'], names = {long:'Long', short:'Short'};
    var coins = sides.map(function (side) { return names[side] + ': ' + coinList(values.coins[side]); }).join(' · ');
    var ignored = sides.filter(function (side) { return values.ignored_coins && (values.ignored_coins[side] || []).length; });
    if (ignored.length) coins += ' · Ignored: ' + ignored.map(function (side) { return names[side] + ': ' + coinList(values.ignored_coins[side]); }).join(' · ');
    hint('coins', 'Config · ' + coins);
    byId('positions').placeholder = 'From config: ' + range(values.total_positions);
    hint('positions', 'Config · ' + sides.map(function (side) { return names[side] + ': ' + range(values.positions[side]); }).join(' · '));
  }
  async function editorRead(path, body, signal, stage) {
    for (var attempt=0;attempt<2;attempt++) {
      try {
        return await request(path,body,null,{readOnly:true,signal:signal,timeout:stage==='GPU check'?120000:60000});
      } catch(exc) {
        if(exc.name==='AbortError' || stopped || signal && signal.aborted)throw exc;
        if(!exc.transient || attempt || exc.timedOut) {
          exc.message='AI Loop '+stage+': '+exc.message;
          throw exc;
        }
      }
    }
  }
  function ensureOptions() {
    if(options.configs)return Promise.resolve();
    return optionsReady || refreshOptions();
  }
  function refreshOptions() {
    var pending=loadOptions(true);
    optionsReady=pending;
    function clear(){if(optionsReady===pending)optionsReady=null;}
    pending.then(clear,clear);
    return pending;
  }
  function resetGpuCheck() {
    if(gpuRequest)gpuRequest.abort();
    gpuRequest=null;
    options.gpu_available=false;
    options.gpu_reason='Checking local GPU compatibility…';
  }
  async function checkGpu() {
    resetGpuCheck();
    syncStart();
    if(byId('execution').value!=='gpu' || !byId('config').value)return;
    var controller=gpuRequest=new AbortController();
    var source=editorSource || {kind:'config',id:byId('config').value};
    var query=new URLSearchParams({probe_only:'true',source_kind:source.kind,source_id:source.id});
    byId('resources').textContent=options.gpu_reason;
    try {
      var result=await editorRead('/options?'+query,null,controller.signal,'GPU check');
      if(controller!==gpuRequest)return;
      if(sourceDigest && result.bundle_digest!==sourceDigest)throw new Error('Starting snapshot changed. Reopen the loop before queueing.');
      options.gpu_available=result.gpu_available===true;
      options.gpu_reason=result.gpu_reason || 'Local GPU is unavailable.';
    } catch(exc) {
      if(controller!==gpuRequest || exc.name==='AbortError')return;
      options.gpu_reason=exc.message;
    } finally {
      if(controller===gpuRequest) {
        gpuRequest=null;
        byId('resources').textContent=options.gpu_available?'Compatible local GPU':options.gpu_reason;
        syncStart();
      }
    }
  }
  async function loadOptions(listOnly) {
    var token=listOnly?++listGeneration:++optionsGeneration;
    var navigation=savedNavigation(), config=byId('config').value || navigation.config_name;
    var query=new URLSearchParams(),controller;
    if(listOnly)query.set('list_only','true');
    else {
      if(defaultsRequest)defaultsRequest.abort();
      controller=defaultsRequest=new AbortController();
      resetGpuCheck();
      query.set('skip_gpu','true');
      if(config)query.set('config_name',config);
      if(editorSource){query.set('source_kind',editorSource.kind);query.set('source_id',editorSource.id);}
    }
    var value;
    try {
      value=await editorRead('/options?'+query,null,controller && controller.signal,listOnly?'configuration list':'configuration defaults');
    } catch(exc) {
      if(listOnly && token!==listGeneration)return optionsReady;
      if(!listOnly && token!==optionsGeneration)return false;
      throw exc;
    } finally {
      if(controller && controller===defaultsRequest)defaultsRequest=null;
    }
    if(listOnly && token!==listGeneration)return optionsReady;
    if(!listOnly && token!==optionsGeneration)return false;
    if(!listOnly && value.missing_config)throw new Error('Starting config is no longer available. Choose a configuration.');
    if (listOnly && options.configs) {
      options.configs=value.configs;
      options.vast=value.vast;
      options.vast_connected=value.vast_connected;
      options.scoring_study_supported=value.scoring_study_supported;
      byId('execution').querySelector('[value="vast"]').disabled=!value.vast_connected;
      syncStart();
      return true;
    }
    options=value;
    if(!listOnly && !editorSource)sourceDigest=value.bundle_digest || null;
    var configNames=value.configs.slice();
    if(editorSource && config && !configNames.includes(config))configNames.push(config);
    choices(byId('config'), configNames.map(function (id) { return {id: id}; }), config || value.config_name);
    choices(byId('execution'), [{id:'cpu',label:'Local CPU'}, {id:'gpu',label:'Local GPU'}, {id:'vast',label:'Vast.ai',disabled:!value.vast_connected}], byId('execution').value || navigation.execution);
    showConfigValues();executionSummary();syncStart();
    return true;
  }
  function syncRunLimit() {
    var mode = byId('run-mode'), cpu = byId('execution').value === 'cpu';
    Array.from(mode.options).forEach(function (option) { if (option.value === 'proxy') option.disabled = cpu; });
    if (cpu && mode.value === 'proxy') mode.value = 'config';
    ['iters', 'proxy', 'hours'].forEach(function (key) { var input = byId('run-' + key), active = mode.value === key; input.disabled = !active; input.required = active; input.parentNode.hidden = !active; });
    byId('run-iters').min = byId('execution').value === 'vast' ? 256 : 1;
    byId('run-hours').max = byId('hours').value || byId('hours').max;
  }
  function number(id, fallback) { var raw = byId(id).value.trim(); return raw === '' ? fallback : Number(raw); }
  function body() {
    var presets = [], targets = {};
    ['gain', 'drawdown', 'uptrend', 'consistency', 'trades', 'robustness'].forEach(function (name) { if (byId(name).checked) { presets.push(name); var target = number(name + '-target', null); if (target !== null) targets[name] = target; } });
    var sides = {}, total = number('positions', null);
    if (byId('direction').value === 'both' && (byId('long').value !== '' || byId('short').value !== '')) { sides = {long: number('long', 0), short: number('short', 0)}; if (total === null) total = sides.long + sides.short; }
    return Object.assign({config_name: byId('config').value, execution: byId('execution').value, scenario_enabled: byId('scenario').checked, strategy_enabled: byId('strategy').checked, hsl_mode: byId('hsl-mode').value,
      goals: {coins: byId('coins').value.split(/[\s,;]+/).filter(Boolean), direction: byId('direction').value, positions: total, max_twe: number('max-twe', null), positions_by_side: sides, presets: presets, targets: targets, text: byId('goals').value},
      run_limit_mode: byId('run-mode').value, run_iters: byId('run-mode').value === 'iters' ? number('run-iters', null) : null, run_proxy: byId('run-mode').value === 'proxy' ? number('run-proxy', null) : null, run_hours: byId('run-mode').value === 'hours' ? number('run-hours', null) : null,
      max_rounds: number('rounds', null), max_runs: number('runs', 10), hours: number('hours', 24), parallel: number('parallel', 1), max_validations: number('validations', 30), patience: number('patience', 3),
      auto_startup_replacement:byId('execution').value==='vast'&&byId('startup-replace').checked,startup_replacement_limit:number('startup-limit',5),
      jev_enabled:jevEnabled,historical_advice:byId('historical-advice').checked,decision_timeout_seconds:number('ai-decision-time',null),model_call_timeout_seconds:number('ai-call-time',null),ai_decision_token_limit:number('ai-token-limit',null),ai_decision_usd_limit:number('ai-usd-limit',null),ai_budget_confirmed:byId('ai-confirm').checked,authorization: true},options.scoring_study_supported?{research_mode:byId('research-mode').value,study_combination_trials:number('study-combinations',3),study_finalists:number('study-finalists',2),study_repetitions:number('study-repetitions',3)}:{});
  }
  function select(id) {
    if (selected !== id) { cancelResultTarget();setupGeneration++; closeReport(); }
    selected = id;workflow.focus=id;selectedRuns=new Set(id?[id]:[]);persistWorkflow();var url = new URL(location.href); if (id) url.searchParams.set('loop_id', id); else url.searchParams.delete('loop_id'); history.replaceState(null, '', url); render();
  }
  function button(parent, label, action) { var node = element('button', label, 'btn'); node.type = 'button'; node.addEventListener('click', action); parent.appendChild(node); return node; }
  var reportWindow, reportOverlay, reportDialog, reportBody, reportTabs, reportTitle, reportView = '', reportRound = 0, reportTab = 'overview';
  var reportSignature = '', reportSuspended=false, diffRequest, diffGeneration = 0, diffOperation = '', diffBaseline = '', reportReturnFocus,reportReturnKey='';
  var trainingGainCache=null;
  var diffState=null;
  var tabNames = {overview:'Overview', goals:'Goals', backtests:'Backtests', performance:'User evaluation', experiments:'Experiments', changes:'Changes', analysis:'AI analysis'};
  function numeric(value) { return typeof value === 'number' && Number.isFinite(value) ? Number(value.toPrecision(6)).toLocaleString() : '—'; }
  function duration(value) { if (value === null || value === undefined) return '—'; value=Math.max(0,Math.floor(value)); return Math.floor(value/3600)+'h '+Math.floor(value%3600/60)+'m '+value%60+'s'; }
  function dateText(value) { return value ? new Date(value*1000).toLocaleString() : 'Not recorded'; }
  function cycleRows(row) {
    if (Array.isArray(row.cycles)) return row.cycles;
    return Array.from(new Set(row.jobs.map(function (job) { return job.round; }))).sort(function (a,b) { return a-b; }).map(function (round) {
      var jobs=row.jobs.filter(function (job) { return job.round===round; }), checks=jobs.filter(function (job) { return job.kind==='validation'; });
      return {round:round,status:'Not validated',backtests:checks.length,completed_backtests:checks.filter(function (job) { return ['complete','completed'].includes(job.status); }).length,goals:[],observations:[],duration_seconds:null};
    });
  }
  function reportNavigation() {
    cancelResultTarget();
    var url=new URL(location.href);
    ['loop_view','loop_cycle','loop_tab','loop_variant','loop_compare'].forEach(function (key) { url.searchParams.delete(key); });
    if (reportView) { url.searchParams.set('loop_view',reportView); url.searchParams.set('loop_tab',reportTab); if(reportView==='cycle'||reportTab==='changes')url.searchParams.set('loop_cycle',String(reportRound)); if(reportTab==='changes'){if(diffOperation)url.searchParams.set('loop_variant',diffOperation);if(diffBaseline)url.searchParams.set('loop_compare',diffBaseline);} }
    history.replaceState(null,'',url);
  }
  function closeReport(clearNavigation) {
    resetDiff(); reportSignature=''; reportView='';reportSuspended=false;
    if(reportWindow)reportWindow.cancel();
    if(reportOverlay){reportOverlay.classList.remove('is-open');reportOverlay.setAttribute('aria-hidden','true');}
    if(clearNavigation!==false)reportNavigation();
    root.querySelectorAll('.loop-cycle-table tbody tr').forEach(function(line){line.classList.remove('selected');});
    var focus=reportReturnFocus&&reportReturnFocus.isConnected?reportReturnFocus:document.getElementById(reportReturnFocus&&reportReturnFocus.id)||document.getElementById('loop-cycle-row-'+reportRound)||Array.from(document.querySelectorAll('.loop-panel tr[data-key]')).find(function(row){return row.dataset.key===(reportReturnKey||selected);});
    if(focus)focus.focus({preventScroll:true});
  }
  function openReport(view,round,tab,operation) {
    resetDiff();
    reportReturnFocus=document.activeElement;var origin=reportReturnFocus&&reportReturnFocus.closest('tr[data-key]');reportReturnKey=origin?origin.dataset.key:'';reportView=view; reportRound=round||0; reportTab=tab||'overview';workflow.focus=view==='cycle'?selected+':'+reportRound:view==='initial'?selected+':initial':selected;persistWorkflow();renderWorkflow();
    diffOperation=operation||'';diffBaseline='';reportSignature=''; reportNavigation(); updateReport();
    root.querySelectorAll('.loop-cycle-table tbody tr').forEach(function(line){line.classList.toggle('selected',view==='cycle'&&Number(line.dataset.cycle)===reportRound);});
  }
  function makeReportDialog() {
    reportOverlay=element('div',undefined,'pbg-modal-overlay');reportOverlay.id='loop-report-overlay';reportOverlay.setAttribute('aria-hidden','true');
    reportDialog=element('div',undefined,'pbg-modal-window loop-report-dialog'); reportDialog.id='loop-report-dialog';
    reportDialog.setAttribute('role','dialog');reportDialog.setAttribute('aria-modal','true');
    reportDialog.setAttribute('aria-labelledby','loop-report-title');
    var header=element('div',undefined,'pbg-modal-head'); reportTitle=element('h3');reportTitle.id='loop-report-title';header.appendChild(reportTitle);
    var debug=button(header,'Debug export',function(){var target=new URL(String(API_BASE).replace(/\/$/,'').replace(/\/api\/optimize-v[89]$/,'')+'/api/debug/main_page',location.origin);if(/^[a-f0-9]{32}$/.test(selected))target.searchParams.set('loop_id',selected);location.href=target.href;});debug.id='loop-debug-export';
    var reportProblem=button(header,'Report this problem',function(){var row=rows.find(function(item){return item.id===selected;});if(row&&window.PBGuiSupport)window.PBGuiSupport.reportError({area:'v8_optimize_ai_loop',loop_id:row.id,message:row.reason||'AI Loop failed',detail:((row.failure||{}).detail)||''},reportProblem);});reportProblem.id='loop-report-problem';reportProblem.hidden=true;
    var close=button(header,'×',function(){closeReport();});close.id='loop-report-close';close.className='pbg-modal-close';close.setAttribute('aria-label','Close');close.title='Close';reportDialog.appendChild(header);
    reportTabs=element('div',undefined,'pbg-modal-tabs');reportTabs.setAttribute('role','tablist');
    Object.keys(tabNames).forEach(function(tab){var item=button(reportTabs,tabNames[tab],function(){if(reportTab!==tab)resetDiff();reportTab=tab;reportSignature='';reportNavigation();updateReport();});item.className='pbg-modal-tab';item.dataset.tab=tab;item.id='loop-report-tab-'+tab;item.setAttribute('role','tab');item.setAttribute('aria-controls','loop-report-body');});
    reportTabs.addEventListener('keydown',function(event){var tabs=Object.keys(tabNames).filter(function(tab){return !document.getElementById('loop-report-tab-'+tab).hidden;}),index=tabs.indexOf(reportTab);if(event.key==='ArrowRight')index=(index+1)%tabs.length;else if(event.key==='ArrowLeft')index=(index+tabs.length-1)%tabs.length;else if(event.key==='Home')index=0;else if(event.key==='End')index=tabs.length-1;else return;event.preventDefault();document.getElementById('loop-report-tab-'+tabs[index]).click();document.getElementById('loop-report-tab-'+tabs[index]).focus();});
    reportDialog.appendChild(reportTabs);reportBody=element('div',undefined,'pbg-modal-body');reportBody.id='loop-report-body';reportBody.setAttribute('role','tabpanel');reportDialog.appendChild(reportBody);
    reportOverlay.appendChild(reportDialog);document.body.appendChild(reportOverlay);
    reportWindow=window.PBGuiFloatingWindow.attach(reportDialog,header,{storage_key:'pbgui.pb' + (/\/optimize-v9(?:\/|$)/.test(location.pathname) ? '9' : '8') + '.loops.report_window'});
    reportOverlay.addEventListener('keydown',function(event){
      if(event.key==='Escape'){event.preventDefault();event.stopPropagation();closeReport();return;}
      if(event.key!=='Tab')return;
      var controls=Array.from(reportDialog.querySelectorAll('button:not(:disabled),select:not(:disabled),a[href],input:not(:disabled),[tabindex="0"]')).filter(function(node){return node.tabIndex>=0&&node.getClientRects().length;});
      if(!controls.length){event.preventDefault();return;}
      var first=controls[0],last=controls[controls.length-1];
      if(event.shiftKey&&document.activeElement===first){event.preventDefault();last.focus();}
      else if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first.focus();}
    });
  }
  function reportSortValue(value) {
    if(typeof value==='number')return sortNumber(value);
    if(value==null)return null;
    var text=String(value).trim();
    if(!text||['—','Unavailable','Not recorded','Not measured'].includes(text))return null;
    var elapsed=text.match(/^(\d+)h (\d+)m (\d+)s$/);
    if(elapsed)return Number(elapsed[1])*3600+Number(elapsed[2])*60+Number(elapsed[3]);
    var parts=new Intl.NumberFormat().formatToParts(12345.6),decimal=parts.find(function(p){return p.type==='decimal';}),group=parts.find(function(p){return p.type==='group';});
    var number=text;
    if(group)number=number.split(group.value).join('');
    if(decimal)number=number.replace(decimal.value,'.');
    number=number.replace(/[\s\u00a0\u202f]/g,'').replace(/^[$€£]/,'').replace(/[%×h]$/,'');
    return /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(number)?sortNumber(Number(number)):text;
  }
  function reportTable(parent,headers,values,sortValues) {
    var wrap=element('div',undefined,'loop-table-scroll'),table=element('table',undefined,'tbl loop-table'),head=element('thead'),line=element('tr'),body=element('tbody');
    var heading=parent.lastElementChild;while(heading&&heading.tagName!=='H4')heading=heading.previousElementSibling;
    var key=JSON.stringify([selected,reportView,reportView==='cycle'?reportRound:null,reportTab,heading?heading.textContent:'',headers]);
    var saved=workflow.report_sorts&&workflow.report_sorts[key],sort=saved&&Number.isInteger(saved.column)&&saved.column>=0&&saved.column<headers.length&&['asc','desc'].includes(saved.direction)?saved:null;
    var tableIndex=parent.querySelectorAll('table').length,controls=[];
    function applySort() {
      Array.from(line.cells).forEach(function(cell,index){var active=sort&&sort.column===index;cell.setAttribute('aria-sort',active?(sort.direction==='asc'?'ascending':'descending'):'none');controls[index].textContent=headers[index]+(active?(sort.direction==='asc'?' ↑':' ↓'):'');});
      if(!sort)return;
      var ordered=Array.from(body.rows).sort(function(a,b){
        var ai=Number(a.dataset.reportIndex),bi=Number(b.dataset.reportIndex);
        var av=sortValues?sortValues[ai][sort.column]:reportSortValue(values[ai][sort.column]),bv=sortValues?sortValues[bi][sort.column]:reportSortValue(values[bi][sort.column]);
        return compareSortValue(av,bv,sort.direction)||ai-bi;
      });
      var fragment=document.createDocumentFragment();ordered.forEach(function(row){fragment.appendChild(row);});body.appendChild(fragment);
    }
    headers.forEach(function(text,index){
      var cell=element('th');cell.setAttribute('scope','col');
      var control=button(cell,text,function(){
        sort={column:index,direction:sort&&sort.column===index&&sort.direction==='asc'?'desc':'asc'};
        var entries=Object.entries(workflow.report_sorts||{}).filter(function(pair){return pair[0]!==key;}).slice(-63);
        entries.push([key,sort]);workflow.report_sorts=Object.fromEntries(entries);persistWorkflow();applySort();
      });control.className='loop-sort';control.id='loop-report-sort-'+tableIndex+'-'+index;controls.push(control);line.appendChild(cell);
    });
    head.appendChild(line);table.appendChild(head);
    values.forEach(function(cells,index){var row=element('tr');row.dataset.reportIndex=String(index);cells.forEach(function(value){row.appendChild(element('td',value===undefined||value===null?'—':String(value)));});body.appendChild(row);});
    table.appendChild(body);wrap.appendChild(table);parent.appendChild(wrap);applySort();return table;
  }
  function goalTable(parent,goals) {
    if(!goals.length){parent.appendChild(element('p','No successful exact comparison recorded.','muted-line'));return;}
    reportTable(parent,['Goal / metric','Target','Previous validated','Current','Change','Result'],goals.map(function(goal){
      var change=goal.delta===null||goal.delta===undefined?'—':(goal.delta>0?'+':'')+metricValue(goal.delta,goal)+(goal.improved===true?' · improved':goal.improved===false&&goal.delta!==0?' · worse':'');
      return [goal.goal+' · '+(goal.metrics||[goal.metric]).join(', ')+' · '+(goal.direction==='min'?'worst window':'mean'),goal.target==null?(goal.goal==='custom'?'Qualitative requirement':'Ranking preference'):metricValue(goal.target,goal),metricValue(goal.previous,goal),metricValue(goal.value,goal),change,goal.value===null||goal.value===undefined?'Not measured':goal.target==null?(goal.goal==='custom'?'Not confirmed':'Measured preference'):goal.confirmed?'Target met':'Target violated'];
    }));
  }
  function observerName(job) {
    var name=job.kind==='observer_holdout'?'Holdout':'Full Time Range';
    if(job.round>=0&&job.comparison_label)name+=' · '+job.comparison_label;
    if(job.selected_for_full_range)name+=' · Selected candidate';
    if(job.previous_selection)name+=' · Previous selection';
    return name;
  }
  function observerProgress(run,round,kind) {
    var summary=(run.observer_summaries||[]).find(function(item){return item.round===round&&item.kind===kind;});
    if(summary)return summary;
    // Old APIs expose recorded jobs only. Never borrow Holdout counters for Full Time Range.
    var jobs=(run.observer_jobs||[]).filter(function(item){return item.round===round&&item.kind===kind&&item.source_round==null;});
    jobs=jobs.filter(function(item,index){return jobs.findIndex(function(other){return other.candidate_id===item.candidate_id;})===index;});
    var terminal=jobs.filter(function(item){return ['complete','completed','failed','error','cancelled','stopped','skipped'].includes(item.status);}).length;
    var successful=jobs.filter(function(item){return ['complete','completed'].includes(item.status)&&item.simulation_complete&&item.report_done!==false;}).length;
    var pending=jobs.filter(function(item){return ['complete','completed'].includes(item.status)&&item.report_done===false;}).length;
    return {expected:jobs.length,terminal:terminal,successful:successful,report_pending:pending,
      report_failed:jobs.filter(function(item){return ['complete','completed'].includes(item.status)&&item.report_done&&!item.simulation_complete;}).length,
      recorded:true,status:terminal<jobs.length||pending?'waiting':'unavailable'};
  }
  function selectedObserver(run,round,kind) {
    var all=run.observer_jobs||[],summary=(run.observer_summaries||[]).find(function(item){return item.round===round&&item.kind===kind;});
    if(summary)return summary.status==='selected'?all.find(function(item){return item.kind===kind&&item.operation===summary.operation&&(item.round===round||item.round===summary.source_round);}):undefined;
    var history=(run.history||[]).find(function(item){return item.round===round;}),cycle=(run.cycles||[]).find(function(item){return item.round===round;});
    var metadata=history||(cycle&&cycle.ai_evaluated?cycle:null);
    if(metadata&&('winner_operation' in metadata||'winner_candidate_id' in metadata)){
      if(!metadata.winner_operation||!metadata.winner_candidate_id)return undefined;
      var training=(run.jobs||[]).find(function(item){return item.operation===metadata.winner_operation&&item.round<=round&&['complete','completed'].includes(item.status);});
      if(!training)return undefined;
      var source=training.round,id=metadata.winner_candidate_id;
      if(id==='baseline'){
        if(training.kind!=='baseline'||source!==-1)return undefined;
        id='starting_config';
      }else{
        var evidence=(run.history||[]).concat(run.cycles||[]).find(function(item){return item.round===source&&(item.observations||[]).some(function(observation){return observation.operation===metadata.winner_operation&&observation.candidate_id===id;});});
        if(training.kind!=='validation'||source<0||!evidence)return undefined;
      }
      return all.find(function(item){return item.kind===kind&&item.candidate_id===id&&(item.source_round==null?item.round:item.source_round)===source&&(item.round===round||item.round===source);});
    }
    var jobs=all.filter(function(item){return item.round===round&&item.kind===kind;}),selection=(run.observer_selections||[]).find(function(item){return item.round===round;});
    if(!selection)return jobs.find(function(item){return item.selected_for_full_range;});
    if(selection.status!=='selected')return undefined;
    return jobs.find(function(item){return kind==='observer_holdout'?item.operation===selection.operation:item.candidate_id===selection.candidate_id;});
  }
  function observerValue(value,metric) {
    if(value==null)return '—';
    if(metric==='gain')return numeric(value)+' ×';
    if(['drawdown','adg','cagr'].includes(metric))return numeric(value*100)+' %';
    if(metric==='recovery_days')return numeric(value*24)+' h';
    return numeric(value);
  }
  function observerSummary(run,round,kind) {
    var job=selectedObserver(run,round,kind),summary=observerProgress(run,round,kind),name=kind==='observer_holdout'?'Holdouts':'Full Time Range';
    if(summary.status==='disabled')return 'Holdout disabled';
    if(job&&['complete','completed'].includes(job.status)&&job.simulation_complete&&job.report_done!==false)return observerValue((job.metrics||{})[optimizeEditorAdapter.isV9?'cagr':'gain'],optimizeEditorAdapter.isV9?'cagr':'gain')+' / '+observerValue((job.metrics||{}).drawdown,'drawdown');
    var counts=summary.terminal+'/'+summary.expected+(summary.recorded?' recorded':'')+' terminal · '+summary.successful+' complete';
    if(summary.report_pending)counts+=' · '+summary.report_pending+' reports pending';
    if(summary.report_failed)counts+=' · '+summary.report_failed+' report errors';
    if(summary.selected_report_status)counts+=' · selected '+summary.selected_report_status;
    return (summary.status==='waiting'?name:'No complete '+(kind==='observer_holdout'?'Holdout':name))+' · '+counts;
  }
  function overviewValue(value,metric,delta) {
    if(value==null)return '—';
    if(/gain/.test(metric))return numeric(value)+' ×';
    if(/drawdown|underwater_pct|^adg|^cagr/.test(metric))return numeric(value*100)+(delta?' pp':' %');
    if(/days/.test(metric))return numeric(value*24)+' h';
    return numeric(value);
  }
  function overviewChange(parent,value,direction,metric,reference) {
    var known=typeof value==='number'&&Number.isFinite(value),change=known&&Math.abs(value)<1e-12?0:value;
    var improved=known&&change!==0&&(direction==='min'?change<0:change>0);
    var node=element('span',known?(change===0?'= ':improved?'↑ ':'↓ ')+(change>0?'+':'')+overviewValue(change,metric,true):'—','loop-metric-change '+(!known||change===0?'is-neutral':improved?'is-better':'is-worse'));
    node.title=known?(change===0?'Unchanged':improved?'Improved':'Worse')+' · '+reference:'No complete reference result';
    parent.appendChild(node);
  }
  function completeComparison(cycle) {
    var observations=cycle.observations||[];
    return !['incomplete','failed','not validated'].includes(cycle.status)&&(!observations.length||observations.some(function(item){return item.assessment&&item.assessment.comparable!==false&&item.assessment.simulation_complete!==false;}));
  }
  function comparisonReference(run,cycles,cycle) {
    var previous=cycles.filter(function(item){return item.round<cycle.round&&(item.ai_evaluated||item.score!=null)&&completeComparison(item);}).pop();
    if(previous)return {goals:previous.goals||[],label:'vs Loop '+(previous.round+1)+' (best exact comparison)'};
    var baseline=run.baseline&&run.baseline.assessment;
    return {goals:baseline&&baseline.comparable!==false&&baseline.simulation_complete!==false?baseline.goals||[]:[],label:'vs unchanged start'};
  }
  function overviewGoals(cell,goals,reference,complete) {
    cell.replaceChildren();cell.classList.add('loop-metric-cell');
    goals=goals.filter(function(goal){return goal.metric||(goal.metrics||[]).length||goal.target!=null;});
    if(!goals.length){cell.appendChild(element('span','—','loop-metric-change is-neutral'));return;}
    goals.forEach(function(goal){
      var metric=goal.metric||(goal.metrics||[])[0]||'',name={gain:'Gain',drawdown:'Drawdown',uptrend:'Uptrend',consistency:'Consistency',trades:'Trades',robustness:'Robustness',custom:'Custom'}[goal.goal]||goal.goal;
      if(goal.goal==='custom'&&metric)name={backtest_completion_ratio:'Completion',liquidated_usd:'Liquidated',liquidated:'Liquidated',exponential_fit_error:'Fit error',equity_choppiness:'Choppiness',equity_jerkiness:'Jerkiness'}[metric]||metric.replace(/_/g,' ');
      var item=element('div',undefined,'loop-metric-line'),label=element('span',name+' '+overviewValue(goal.value,metric,false));
      label.title=metric+' · '+(goal.direction==='min'?'worst window':'mean');item.appendChild(label);
      var prior=(reference.goals||[]).find(function(other){return other.goal===goal.goal&&(other.metric||(other.metrics||[])[0])===metric;});
      var delta=complete&&prior&&typeof prior.value==='number'&&typeof goal.value==='number'?goal.value-prior.value:null;
      overviewChange(item,delta,goal.direction,metric,reference.label);cell.appendChild(item);
    });
  }
  function overviewObserver(cell,run,round,kind,specificJob) {
    var job=specificJob||selectedObserver(run,round,kind);
    cell.replaceChildren();cell.classList.add('loop-metric-cell');
    if(!job||!['complete','completed'].includes(job.status)||!job.simulation_complete||job.report_done===false){cell.textContent=specificJob?(specificJob.display_status||specificJob.status):observerSummary(run,round,kind);return;}
    if(job.comparison_label)cell.title=job.comparison_label+(job.selected_for_full_range?' · Selected candidate':'');
    [optimizeEditorAdapter.isV9?'cagr':'gain','drawdown'].forEach(function(metric){var item=element('div',undefined,'loop-metric-line');item.appendChild(element('span',(metric==='cagr'?'CAGR ':metric==='gain'?'Gain ':'DD ')+overviewValue((job.metrics||{})[metric],metric,false)));overviewChange(item,(job.delta_previous||{})[metric],metric==='drawdown'?'min':'max',metric,round===0?'vs unchanged start':'vs Loop '+round);cell.appendChild(item);});
  }
  function userEvaluation(parent,run,round) {
    var compareActions=element('div',undefined,'panel-toolbar');parent.appendChild(compareActions);
    parent.appendChild(element('p','Automatic backtests for your evaluation. These results are excluded from AI, JEV, goal scores, stopping decisions and learned knowledge.','muted-line'));
    parent.appendChild(element('p','Both report kinds evaluate eligible comparison candidates. The displayed result follows the CPU training winner, including the unchanged start. Historical runs may retain an earlier Holdout selection.','muted-line'));
    var jobs=(run.observer_jobs||[]).filter(function(job){return round==null||job.round===round;}).sort(function(a,b){return a.round-b.round||a.kind.localeCompare(b.kind);});
    var viewKey=run.id+':'+(round==null?'all':round),views=workflow.evaluation_views||{},saved=views[viewKey]||{};
    var chosen=new Set((Array.isArray(saved.selected)?saved.selected:[]).filter(function(operation){return jobs.some(function(job){return job.operation===operation&&evaluationComparable(job);});}));
    var comparableJobs=new Map(jobs.filter(evaluationComparable).map(function(job){return [job.operation,job];}));
    function selectedOfKind(kind){return Array.from(chosen).filter(function(operation){var job=comparableJobs.get(operation);return job&&job.kind===kind;});}
    var kindComparisons=['observer_holdout','observer_full_range'].map(function(kind){
      var label=kind==='observer_holdout'?'Compare selected Holdouts':'Compare selected Full Time Ranges';
      var control=button(compareActions,label,function(){openEvaluationComparison(run,'selected',selectedOfKind(kind));});
      control.id='loop-evaluation-compare-'+kind;
      return {kind:kind,label:label,control:control};
    });
    function saveView(){var entries=Object.entries(views).filter(function(pair){return pair[0]!==viewKey;}).slice(-31);entries.push([viewKey,{hide_duplicates:!!saved.hide_duplicates,selected:Array.from(chosen)}]);workflow.evaluation_views=Object.fromEntries(entries);persistWorkflow();}
    var tools=element('div',undefined,'panel-toolbar'),label=element('label',undefined,'chk-row'),hide=element('input');hide.type='checkbox';hide.id='loop-evaluation-deduplicate';hide.checked=!!saved.hide_duplicates;label.appendChild(hide);label.appendChild(element('span','Filter out duplicates'));tools.appendChild(label);
    hide.addEventListener('change',function(){saved.hide_duplicates=hide.checked;saveView();reportSignature='';updateReport();});
    var compareSelected=button(tools,'Compare selected',function(){openEvaluationComparison(run,'selected',Array.from(chosen));});compareSelected.id='loop-evaluation-compare-selected';
    var deepSearch=button(tools,'Optimize until stagnation',async function(){
      if(chosen.size!==1)return;
      var operation=Array.from(chosen)[0],navigation=state.navigationSeq;
      function current(){return navigation===state.navigationSeq&&selected===run.id&&chosen.size===1&&chosen.has(operation);}
      deepSearch.disabled=true;
      try{
        var bundle=await request('/'+run.id+'/deep-search-config',{operation:operation});
        if(!current())return;
        var root=String(API_BASE).replace(/\/$/,'').replace(/\/api\/optimize-v[89]$/,'');
        var draft=bundle.draft_id?{draft_id:bundle.draft_id}:null;
        if(!draft){
          if(/\/optimize-v9(?:\/|$)/.test(API_BASE))throw new Error('Restart the PBGui API to activate the native optimizer handoff.');
          var response=await fetch(root+'/api/backtest-'+/\/optimize-(v[89])(?:\/|$)/.exec(API_BASE)[1]+'/optimize-draft',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({config:bundle.config,override_configs:bundle.override_configs})});
          if(!response.ok)throw new Error('Could not prepare deep search ('+response.status+')');
          draft=await response.json();
        }
        if(!current())return;
        var url=new URL(location.href);url.search='';url.hash='';
        url.searchParams.set('opt_draft_id',draft.draft_id);url.searchParams.set('draft_name',bundle.name);
        location.href=url.href;
      }catch(error){if(current())toast(error.message||String(error),'err');}
      finally{selectedChanged();}
    });deepSearch.id='loop-evaluation-deep-search';
    function selectedChanged(){saveView();compareSelected.disabled=chosen.size<2;compareSelected.textContent='Compare selected ('+chosen.size+')';deepSearch.disabled=chosen.size!==1;kindComparisons.forEach(function(item){var count=selectedOfKind(item.kind).length;item.control.disabled=count<2;item.control.textContent=item.label+' ('+count+')';});}
    selectedChanged();parent.appendChild(tools);
    if(saved.hide_duplicates){var seen=new Set();jobs=jobs.filter(function(job,index){var key=job.kind+':'+(job.operation||job.name||String(index));if(seen.has(key))return false;seen.add(key);return true;});}
    if(!jobs.length){parent.appendChild(element('p',run.observer_enabled?'User evaluations are queued after the start comparison and each round’s exact comparison.':'No automatic user evaluations were recorded for this older run.','muted-line'));return;}
    var metricColumns=optimizeEditorAdapter.isV9?['gain','cagr','drawdown','recovery_days','sharpe','sortino']:['gain','drawdown','recovery_days','adg','sharpe','sortino','trades'];
    var metricLabels={cagr:'CAGR',gain:'Gain',drawdown:'Drawdown',recovery_days:'Recovery',adg:'ADG',sharpe:'Sharpe',sortino:'Sortino',trades:'Fills'};
    var table=reportTable(parent,['Round / period','Status',optimizeEditorAdapter.isV9?'Training winner':'Legacy score','Duration'].concat(metricColumns.map(function(metric){return metricLabels[metric];})),jobs.map(function(job){var metrics=job.metrics||{};return [job.round<0?'Unchanged start · '+observerName(job):'Loop '+(job.round+1)+' · '+observerName(job),job.display_status||job.status,optimizeEditorAdapter.isV9?(job.ai_selected?'Selected':'—'):numeric(job.holdout_score),duration(job.run_started_at&&job.ended_at?job.ended_at-job.run_started_at:null)].concat(metricColumns.map(function(metric){return observerValue(metrics[metric],metric);}));}),jobs.map(function(job){var metrics=job.metrics||{};return [[job.round,observerName(job)],sortText(job.display_status||job.status),optimizeEditorAdapter.isV9?(job.ai_selected?1:0):sortNumber(job.holdout_score),job.run_started_at&&job.ended_at?sortNumber(job.ended_at-job.run_started_at):null].concat(metricColumns.map(function(metric){return sortNumber(metrics[metric]);}));}));
    Array.from(table.tBodies[0].rows).forEach(function(line){var job=jobs[Number(line.dataset.reportIndex)];backtestButton(line.cells[0],run,job);nativeLogButton(line.cells[0],run,[job]);editBacktestButton(line.cells[0],run,job);if(evaluationComparable(job))tableSelection(line,job.operation,function(){return chosen;},selectedChanged,selectedChanged,true);});
    jobs.forEach(function(job){
      parent.appendChild(element('h4',(job.round<0?'Unchanged start':'Loop '+(job.round+1))+' · '+observerName(job)));
      if((job.windows||[]).length)reportTable(parent,['Window','Start','End','Exchanges'],job.windows.map(function(window){return [window.label||observerName(job),window.start_date,window.end_date,(window.exchanges||[]).join(', ')];}));
      if(job.error)parent.appendChild(element('p',job.error,'loop-error'));
      if(!job.simulation_complete){parent.appendChild(element('p',job.report_done?'No complete simulation available; deltas are unavailable.':'Waiting for complete simulation results.','muted-line'));return;}
      if(job.round<0)return;
      reportTable(parent,['Metric','Current','Change vs start','Change vs previous round'],metricColumns.map(function(metric){return [{cagr:'CAGR',gain:'Gain',drawdown:'Drawdown',recovery_days:'Recovery time',adg:'ADG',sharpe:'Sharpe',sortino:'Sortino',trades:'Fills'}[metric],observerValue((job.metrics||{})[metric],metric),observerValue((job.delta_start||{})[metric],metric),observerValue((job.delta_previous||{})[metric],metric)];}));
    });
  }
  function resetDiff() {
    if(diffRequest)diffRequest.abort();
    diffRequest=null;diffGeneration++;diffState=null;
  }
  function normalizeDiff(row,cycle) {
    var jobs=row.jobs.filter(function(job){return job.kind==='optimizer';}), variants=jobs.filter(function(job){return job.round===cycle.round;});
    if(!variants.length)return null;
    if(!variants.some(function(job){return job.operation===diffOperation;}))diffOperation=variants[0].operation;
    var prior=jobs.filter(function(job){return job.round<cycle.round;});
    if(!diffBaseline||diffBaseline===diffOperation||diffBaseline!=='initial'&&!jobs.some(function(job){return job.operation===diffBaseline;}))diffBaseline=prior.length?prior[prior.length-1].operation:'initial';
    var operation=variants.find(function(job){return job.operation===diffOperation;}),baseline=jobs.find(function(job){return job.operation===diffBaseline;});
    var before=diffBaseline==='initial'?row.initial_snapshot_digest:baseline&&baseline.snapshot_digest;
    // Older APIs cannot identify snapshot content: retain their conservative invalidation.
    var revisions=before&&operation.snapshot_digest?[before,operation.snapshot_digest]:JSON.stringify(row,reportReplacer);
    return {jobs:jobs,variants:variants,key:JSON.stringify([row.id,reportView,cycle.round,diffOperation,diffBaseline,revisions])};
  }
  function reportReplacer(key,value) {
    return ['updated_at','duration_seconds','last_observed_at'].includes(key)?undefined:value;
  }
  function renderDiff(row,cycle,comparison) {
    if(!comparison){resetDiff();reportBody.appendChild(element('p','No optimizer snapshot for this round.'));return;}
    if(!diffState){
      var container=element('div'),selectors=element('div',undefined,'loop-diff-selectors'),output=element('div');
      container.appendChild(selectors);container.appendChild(output);reportBody.appendChild(container);
      diffState={container:container,selectors:selectors,output:output,key:'',status:'empty'};
    }
    var held=diffState;
    function selector(label,id,values,selectedValue,change){
      var input=document.getElementById(id);
      if(!input){var field=element('label',label);input=element('select');input.id=id;input.addEventListener('change',change);field.appendChild(input);held.selectors.appendChild(field);}
      var signature=JSON.stringify(values);
      if(input.dataset.options!==signature){input.replaceChildren();values.forEach(function(value){var option=element('option',value.label);option.value=value.value;input.appendChild(option);});input.dataset.options=signature;}
      if(input.value!==selectedValue)input.value=selectedValue;
    }
    if(reportView==='run')selector('Round','loop-diff-round',cycleRows(row).filter(function(item){return row.jobs.some(function(job){return job.kind==='optimizer'&&job.round===item.round;});}).map(function(item){return {value:String(item.round),label:'Loop '+(item.round+1)};}),String(reportRound),function(){reportRound=Number(this.value);diffOperation='';diffBaseline='';reportSignature='';reportNavigation();updateReport();});
    selector('Optimizer variant','loop-diff-operation',comparison.variants.map(function(job){return {value:job.operation,label:job.name};}),diffOperation,function(){diffOperation=this.value;reportSignature='';reportNavigation();updateReport();});
    selector('Compare with','loop-diff-baseline',[{value:'initial',label:'Starting config'}].concat(comparison.jobs.filter(function(job){return job.operation!==diffOperation;}).map(function(job){return {value:job.operation,label:'Round '+(job.round+1)+' · '+job.name};})),diffBaseline,function(){diffBaseline=this.value;reportSignature='';reportNavigation();updateReport();});
    reportNavigation();
    if(held.key===comparison.key&&['pending','complete'].includes(held.status))return;
    held.key=comparison.key;held.status='pending';
    var output=held.output;output.replaceChildren(element('p','Loading parameter diff…','muted-line'));
    var started=performance.now(),token=++diffGeneration;if(diffRequest)diffRequest.abort();diffRequest=new AbortController();
    fetch(base+'/'+encodeURIComponent(row.id)+'/diff?operation='+encodeURIComponent(diffOperation)+'&baseline='+encodeURIComponent(diffBaseline),{credentials:'same-origin',cache:'no-store',signal:diffRequest.signal}).then(async function(response){var data=await response.json();if(!response.ok)throw new Error(data.detail||'Diff unavailable');return data;}).then(function(data){
      if(token!==diffGeneration)return;
      if(!reportOverlay.classList.contains('is-open')){held.status='failed';return;}
      held.status='complete';output.replaceChildren();
      var variant=comparison.variants.find(function(job){return job.operation===diffOperation;});
      if(variant&&variant.reason)output.appendChild(element('p',variant.reason,'loop-analysis'));
      if(!data.fields.length)output.appendChild(element('p','No parameter changes.'));
      else reportTable(output,['Parameter','Before','After'],data.fields.map(function(field){return [field.path,JSON.stringify(field.before),JSON.stringify(field.after)];}));
      if(data.truncated)output.appendChild(element('p','Diff exceeds 4096 fields.','loop-error'));
      navigationTiming('diff',started);
      if(!document.documentElement.hasAttribute('data-pbgui-loop-first-diff-ms'))navigationTiming('first-diff',0);
    }).catch(function(exc){if(token===diffGeneration){held.status='failed';if(exc.name!=='AbortError')output.replaceChildren(element('p',exc.message,'loop-error'));}});
  }
  function updateReport() {
    if(!reportView||!reportDialog||reportSuspended||reportBody.querySelector('table[data-selecting]'))return;
    var row=rows.find(function(item){return item.id===selected;});if(!row)return;
    if(row.summary_only){
      reportTitle.textContent=reportView==='cycle'?'Round '+(reportRound+1)+' · Loading…':'Loading Loop report…';
      reportBody.textContent=row._detail_error||'Loading Loop report…';
      reportTabs.querySelectorAll('button').forEach(function(item){item.classList.toggle('selected',item.dataset.tab===reportTab);item.setAttribute('aria-selected',String(item.dataset.tab===reportTab));});
      if(!reportOverlay.classList.contains('is-open')){reportOverlay.classList.add('is-open');reportOverlay.setAttribute('aria-hidden','false');reportWindow.fit();}
      return;
    }
    if(reportTab==='backtests')loadTrainingGains(row,reportView==='cycle'?reportRound:null);
    var cycles=cycleRows(row),cycle=cycles.find(function(item){return item.round===reportRound;});
    if(reportView==='cycle'&&!cycle){
      if(row._detail_revision!==row.view_revision){
        reportTitle.textContent='Round '+(reportRound+1)+' · Loading…';reportBody.textContent='Loading Loop report…';
        if(!reportOverlay.classList.contains('is-open')){reportOverlay.classList.add('is-open');reportOverlay.setAttribute('aria-hidden','false');reportWindow.fit();}
        return;
      }
      closeReport();uiErrorPanel=state.panel;uiError='The selected round is no longer available.';showMessages();return;
    }
    if(reportView==='run'&&reportTab==='changes'&&!cycles.some(function(item){return item.round===reportRound;}))reportRound=cycles.length?cycles[cycles.length-1].round:0;
    var diffCycle=reportTab==='changes'?(reportView==='cycle'?cycle:reportView==='initial'?cycles[0]:cycles.find(function(item){return item.round===reportRound;})):null;
    var comparison=diffCycle?normalizeDiff(row,diffCycle):null;
    if(!diffCycle||!comparison)resetDiff();
    var signature=JSON.stringify([reportView,reportRound,reportTab,diffOperation,diffBaseline,row],reportReplacer);
    if(signature===reportSignature&&!(diffState&&diffState.status==='failed')){var clock=reportBody.querySelector('[data-report-duration]');if(clock&&cycle)clock.textContent=duration(cycle.duration_seconds);return;}
    reportSignature=signature;
    var scroll=reportBody.scrollTop,focus=document.activeElement&&document.activeElement.id;
    var continueRound=reportView==='cycle'?reportRound:null;
    var rebaseline=(row.rebaseline_rounds||[]).length>0&&(reportView==='run'||reportView==='cycle'&&row.rebaseline_rounds.includes(continueRound));
    var continueKey=(rebaseline||reportView==='run'&&row.best||reportView==='cycle'&&canContinueRound(cycle))?JSON.stringify([row.id,reportView,continueRound,rebaseline]):'';
    var controls=reportBody.firstElementChild;
    if(row.scoring_study)continueKey='';
    var confirms=reportView==='run'&&reportTab==='experiments'&&row.ended&&row.scoring_study&&(row.scoring_study.confirmation_options||[]).length;
    if(confirms)continueKey='confirm:'+row.id;
    if(!continueKey||!controls||controls.dataset.continuationKey!==continueKey)controls=null;
    // Keep the live form attached: removing/reinserting even the same input loses focus.
    Array.from(reportBody.childNodes).forEach(function(node){if(node!==controls&&!(diffCycle&&diffState&&node===diffState.container))node.remove();});
    if(continueKey&&!controls){if(confirms)confirmationControls(reportBody,row,continueKey);else continuationControls(reportBody,row,continueRound,continueKey,rebaseline);reportBody.prepend(reportBody.lastElementChild);}
    if(reportTab==='analysis')button(reportBody,'View instructions',function(){closeReport();PBGuiLoopInstructions.openRun(row.id);});
    if(reportView==='run'&&reportTab==='overview')resultSummary(reportBody,row);
    reportTitle.textContent=reportView==='cycle'?'Round '+(reportRound+1)+' · '+cycle.status:reportView==='initial'?'Initial result evaluation':'Loop details';
    reportTabs.querySelectorAll('button').forEach(function(item){item.hidden=item.dataset.tab==='experiments'&&!row.scoring_study;var selectedTab=item.dataset.tab===reportTab;item.classList.toggle('selected',selectedTab);item.setAttribute('aria-selected',String(selectedTab));item.tabIndex=selectedTab?0:-1;});
    reportBody.setAttribute('aria-labelledby','loop-report-tab-'+reportTab);
    if(reportTab==='performance')userEvaluation(reportBody,row,reportView==='cycle'?reportRound:reportView==='initial'?-1:null);
    else if(reportTab==='experiments')renderStudy(reportBody,row.scoring_study);
    else if(reportView==='run'&&reportTab==='changes')renderDiff(row,diffCycle,comparison);
    else if(reportView==='run'&&reportTab==='backtests')trainingBacktests(reportBody,row,null);
    else if(reportView==='cycle'){
      var jobs=row.jobs.filter(function(job){return job.round===reportRound;});
      if(reportTab==='overview'){
        var overview=element('div',undefined,'form-row cols-4 loop-summary');[['Status',cycle.status],['Duration',duration(cycle.duration_seconds)],['Backtests',cycle.completed_backtests+' / '+cycle.backtests],['AI selection',cycle.ai_evaluated?(cycle.winner_candidate_id||'No qualified winner'):'Not recorded']].forEach(function(pair){var card=element('div');card.appendChild(element('span',pair[0]));var val=element('strong',pair[1]);if(pair[0]==='Duration')val.dataset.reportDuration='';card.appendChild(val);overview.appendChild(card);});reportBody.appendChild(overview);
        reportTable(reportBody,['Started','Finished','Timing'],[[dateText(cycle.started_at),cycle.active?'Running':dateText(cycle.ended_at),cycle.duration_estimated?'Estimated from legacy timestamps':'Recorded']],[[sortNumber(cycle.started_at),cycle.active?null:sortNumber(cycle.ended_at),cycle.duration_estimated?'Estimated from legacy timestamps':'Recorded']]);
        reportTable(reportBody,['Job','Kind','Status','Duration'],jobs.map(function(job){return [job.name,job.kind,job.status,duration(job.run_started_at&&job.ended_at?job.ended_at-job.run_started_at:null)];}));
        jobs.filter(function(job){return job.error||job.result_error;}).forEach(function(job){reportBody.appendChild(element('p',job.name+': '+(job.error||job.result_error),'loop-error'));});
      } else if(reportTab==='goals')goalTable(reportBody,cycle.goals||[]);
      else if(reportTab==='changes')renderDiff(row,cycle,comparison);
      else if(reportTab==='backtests'){
        trainingBacktests(reportBody,row,reportRound);
      } else {
        if(cycle.reason){reportBody.appendChild(element('h4','Cycle evaluation'));reportBody.appendChild(element('p',cycle.reason,'loop-analysis'));}
        if(cycle.knowledge){reportBody.appendChild(element('h4','Findings'));reportBody.appendChild(element('p',cycle.knowledge,'loop-analysis'));}
        jobs.filter(function(job){return job.kind==='optimizer';}).forEach(function(job){reportBody.appendChild(element('h4',job.name));reportBody.appendChild(element('p',job.reason||'No AI rationale recorded.','loop-analysis'));reportBody.appendChild(element('p','Applied native iters: '+numeric(job.native_iters),'muted-line'));});
      }
    } else if(reportView==='initial'){
      var initial=row.bootstrap;
      row.jobs.filter(function(job){return job.kind==='baseline';}).forEach(function(job){var actions=element('div',undefined,'panel-toolbar');actions.appendChild(element('span','Unchanged starting baseline · '+job.status));nativeLogButton(actions,row,[job]);backtestButton(actions,row,job);reportBody.appendChild(actions);});
      if(row.baseline)goalTable(reportBody,row.baseline.assessment.goals||[]);
      if(!initial)reportBody.appendChild(element('p','No initial saved-result evaluation was recorded.'));
      else if(reportTab==='analysis'){reportBody.appendChild(element('p',initial.reason||'Evaluation pending.','loop-analysis'));if(initial.knowledge)reportBody.appendChild(element('p',initial.knowledge,'loop-analysis'));}
      else if(reportTab==='changes'){var initialCycle=cycles[0];if(initialCycle){renderDiff(row,initialCycle,comparison);}else reportBody.appendChild(element('p','No optimizer snapshot yet.'));}
      else if(reportTab==='backtests')reportBody.appendChild(element('p','Historical optimizer results require separate exact comparison backtests. Open a round to inspect those jobs.'));
      else {reportBody.appendChild(element('p','Status: '+initial.status));reportBody.appendChild(element('p',(initial.candidate_count||0)+' historical candidates · pending exact comparison'));reportTable(reportBody,['Saved result run'],(initial.sources||[]).map(function(source){return [source];}));if(reportTab==='goals')reportTable(reportBody,['Goal','Metrics','Target'],(row.rubric||[]).map(function(rule){return [rule.goal,rule.metrics.join(', '),numeric(rule.target)];}));}
    } else {
      if(reportTab==='analysis'){reportBody.appendChild(element('h4','Goal interpretation'));reportBody.appendChild(element('p',row.interpretation||'Not recorded.','loop-analysis'));if(row.status!=='failed'){if(row.reason)reportBody.appendChild(element('p',row.reason,'loop-analysis'));if(row.last_error&&row.last_error!==row.reason)reportBody.appendChild(element('p',row.last_error,'loop-error'));}}
      else if(reportTab==='goals') {
        var measured=cycles.filter(function(cycle){return cycle.ai_evaluated||cycle.score!=null;}), latest=measured[measured.length-1];
        if(!latest) reportBody.appendChild(element('p','No confirmed exact-backtest comparison yet.'));
        else reportTable(reportBody,['Goal / metric'].concat(measured.map(function(cycle){return 'Loop '+(cycle.round+1);})), latest.goals.map(function(goal){return [goal.goal+' · '+goal.metrics.join(', ')].concat(measured.map(function(cycle){var item=(cycle.goals||[]).find(function(value){return value.goal===goal.goal&&value.metrics.join(',')===goal.metrics.join(',');});return item?metricValue(item.value,item)+(item.delta==null?'':item.improved?' ↑':item.delta!==0?' ↓':' ='):'—';}));}));
      }
      else {if(row.best)button(reportBody,'Download best comparison config',async function(){try{var payload=await request('/'+row.id+'/best-config'),url=URL.createObjectURL(new Blob([JSON.stringify(payload,null,4)],{type:'application/json'})),link=element('a');link.href=url;link.download='pb'+optimizeEditorAdapter.version.slice(1)+'-loop-'+row.id+'.json';link.click();setTimeout(function(){URL.revokeObjectURL(url);},1000);}catch(exc){error(exc);}});reportTable(reportBody,['Field','Value'],[['Status',row.status],['Execution',({cpu:'Local CPU',gpu:'Local GPU',vast:'Vast.ai'}[row.settings.execution]||row.settings.execution)],['AI calls',row.ai_calls],['Token reserve',row.ai_tokens_reserved],['JEV',row.jev_status||'Not recorded'],['JEV reserved cost','$'+Number(row.jev_usd_reserved||0).toFixed(4)],['Deadline',dateText(row.deadline)],['Final holdout',row.holdout_used?'Used':row.holdout_available?'Available':'Unavailable'],['Passivbot revision',(row.fingerprint||{}).pb8||'Unknown'],['Data status',(row.fingerprint||{}).data_status||'Unknown'],['AI USD reserve',row.usd_status==='subscription'?'Subscription / unavailable':row.usd_status==='provider_billed'?'DeepSeek API / unavailable':'$'+Number(row.ai_usd_reserved||0).toFixed(4)]]);}
    }
    if(reportView==='run'&&reportTab==='overview')renderAIRecovery(reportBody,row);
    document.getElementById('loop-report-problem').hidden=row.status!=='failed';
    if(row.status==='failed'&&['overview','analysis'].includes(reportTab)&&(reportView==='run'||reportView==='initial'&&row.phase==='bootstrap'||reportView==='cycle'&&reportRound===((row.failure||{}).round==null?row.round:row.failure.round)))terminationReport(reportBody,row);
    if(row._detail_error){var detailNotice=element('p',row._detail_error,'loop-error');detailNotice.setAttribute('role','status');reportBody.prepend(detailNotice);}
    reportSignature=JSON.stringify([reportView,reportRound,reportTab,diffOperation,diffBaseline,row],reportReplacer);
    reportBody.scrollTop=scroll;if(!reportOverlay.classList.contains('is-open')){reportOverlay.classList.add('is-open');reportOverlay.setAttribute('aria-hidden','false');reportWindow.fit();document.getElementById('loop-report-close').focus();}else if(focus){var focused=document.getElementById(focus);if(focused&&reportDialog.contains(focused))focused.focus({preventScroll:true});}
  }
  function executionName(value){return {cpu:'Local CPU',gpu:'Local GPU',vast:'Vast.ai',vast_cpu:'Vast CPU (reused)',validation:'Local CPU'}[value]||'Unknown';}
  function metricValue(value,goal){
    if(value==null)return '—';var metric=goal.metric||(goal.metrics||[])[0]||'';
    if(metric.includes('days'))return numeric(value)+' days ('+numeric(value*24)+' h)';
    if(/drawdown|underwater_pct|gain|^adg/.test(metric))return numeric(value*100)+' %';
    return numeric(value);
  }
  var resultsGeneration=0;
  function hasEvaluationResults(run,kind){return !!run&&(run.observer_jobs||[]).some(function(job){return job.kind===kind&&job.simulation_complete&&['complete','completed'].includes(job.status)&&job.log_available;});}
  function evaluationComparable(job){return job&&/^[a-f0-9]{32}$/.test(job.operation||'')&&['observer_holdout','observer_full_range'].includes(job.kind)&&job.simulation_complete&&['complete','completed'].includes(job.status)&&job.log_available;}
  function openEvaluationComparison(run,kind,operations){
    if(kind==='selected'){
      operations=Array.from(new Set(operations||[])).filter(function(operation){return (run.observer_jobs||[]).some(function(job){return job.operation===operation&&evaluationComparable(job);});});
      if(operations.length<2)return;
    }else if(!hasEvaluationResults(run,kind))return;
    try{sessionStorage.removeItem('pbgui.loopEvaluationComparison');}catch(_){}
    select(run.id);
    var origin=new URL(location.href),url=new URL(origin);
    url.pathname=url.pathname.replace(/\/optimize-(v[89])\/main_page$/, '/backtest-$1/main_page');url.search='';url.hash='';
    url.searchParams.set('panel','results');url.searchParams.set('result_loop',run.id);url.searchParams.set('result_evaluation',kind);
    if(kind==='selected'){
      try{
        var selectionId=Array.from(crypto.getRandomValues(new Uint8Array(16)),function(byte){return byte.toString(16).padStart(2,'0');}).join('');
        var savedTargets=JSON.parse(sessionStorage.getItem('pbgui.loopEvaluationTargets')||'{}');
        var targets=Object.fromEntries(Object.entries(savedTargets).slice(-15));targets[selectionId]={run:run.id,operations:operations};
        sessionStorage.setItem('pbgui.loopEvaluationTargets',JSON.stringify(targets));
        url.searchParams.set('result_selection',selectionId);url.searchParams.set('result_compare','1');
      }catch(exc){error(new Error('Cannot preserve the selected evaluations for comparison: '+exc.message));return;}
    }
    var back=new URL(origin);back.search='';['loop_id','loop_view','loop_cycle','loop_tab','loop_variant','loop_compare','loop_log_run','loop_log'].forEach(function(key){if(origin.searchParams.has(key))back.searchParams.set(key,origin.searchParams.get(key));});back.hash=state.panel;
    url.searchParams.set('loop_return',back.pathname+back.search+back.hash);leaveForBacktest(url,back);
  }
  function editBacktestButton(parent,run,job){
    if(!['complete','completed'].includes(job.status))return;
    var control=button(parent,'Open as backtest',async function(){
      control.disabled=true;
      var navigation=state.navigationSeq,reportLocation=[reportView,reportRound,reportTab].join(':');
      function current(){return navigation===state.navigationSeq&&selected===run.id&&reportLocation===[reportView,reportRound,reportTab].join(':');}
      try{
        var bundle=await request('/'+run.id+'/backtest-config',{operation:job.operation});
        if(!current())return;
        var root=String(API_BASE).replace(/\/$/,'').replace(/\/api\/optimize-v[89]$/,'');
        var response=await fetch(root+'/api/backtest-'+optimizeEditorAdapter.version+'/optimize-draft',{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json'},body:JSON.stringify({config:bundle.config,override_configs:bundle.override_configs})});
        var draft=await response.json();if(!response.ok)throw new Error(typeof draft.detail==='string'?draft.detail:'Could not prepare backtest');
        if(!current())return;
        var back=new URL(location.href),url=new URL(back);url.pathname=url.pathname.replace(/\/optimize-(v[89])\/main_page$/, '/backtest-$1/main_page');url.search='';url.hash='configs';
        url.searchParams.set('opt_draft_id',draft.draft_id);url.searchParams.set('draft_name',bundle.name);
        url.searchParams.set('loop_return',back.pathname+back.search+back.hash);leaveForBacktest(url,back);
      }catch(exc){error(exc);}finally{control.disabled=false;}
    });
    control.title='Open the exact candidate and period in Backtest. Review and start it there; this action starts nothing.';
  }
  function loadTrainingGains(run,round){
    if(!optimizeEditorAdapter.isV9)return;
    if(!trainingGainCache||trainingGainCache.id!==run.id)trainingGainCache={id:run.id,values:new Map(),flight:false,retryAt:0,error:''};
    var cache=trainingGainCache;
    if(cache.flight||Date.now()<cache.retryAt)return;
    var operations=run.jobs.filter(function(job){
      var known=cache.values.get(job.operation);
      return ['baseline','validation','holdout'].includes(job.kind)&&['complete','completed'].includes(job.status)&&
        (round==null||job.round===round)&&(!known||known.gain==null&&known.revision!==run.view_revision);
    }).slice(0,4).map(function(job){return job.operation;});
    if(!operations.length)return;
    var navigation=state.navigationSeq,panel=state.panel;cache.flight=true;
    request('/'+run.id+'/training-gains',{operations:operations},'POST',{readOnly:true}).then(function(value){
      if(stopped||cache!==trainingGainCache||navigation!==state.navigationSeq||panel!==state.panel)return;
      operations.forEach(function(operation){var gain=(value.gains||{})[operation];cache.values.set(operation,{gain:typeof gain==='number'&&Number.isFinite(gain)?gain:null,revision:run.view_revision});});
      cache.error='';
    }).catch(function(exc){
      if(cache!==trainingGainCache||exc.name==='AbortError')return;
      cache.retryAt=Date.now()+5000;cache.error='Gain data could not be loaded. Retrying automatically…';
    }).finally(function(){
      cache.flight=false;
      if(!stopped&&cache===trainingGainCache&&navigation===state.navigationSeq&&panel===state.panel&&selected===run.id&&reportTab==='backtests'){
        reportSignature='';updateReport();
      }
    });
  }
  function trainingBacktests(parent,run,round){
    var jobs=run.jobs.filter(function(job){return ['baseline','validation','holdout'].includes(job.kind)&&(round==null||job.round===round);});
    var tools=element('div',undefined,'panel-toolbar');
    button(tools,'Holdout and Full Time Range results',function(){reportTab='performance';reportSignature='';reportNavigation();updateReport();});parent.appendChild(tools);
    var comparison=run.comparison||{};reportTable(parent,['Comparison period','Exchanges'],[[[comparison.start_date,comparison.end_date].filter(Boolean).join(' → ')||'Not recorded',(comparison.exchanges||[]).join(', ')||'Not recorded']]);
    if(!jobs.length){parent.appendChild(element('p','No training comparison backtests yet.','muted-line'));return;}
    var cycles=cycleRows(run);
    function assessment(job){
      var cycle=cycles.find(function(item){return item.round===job.round;}),obs=cycle&&(cycle.observations||[]).find(function(item){return item.operation===job.operation;});
      return obs&&obs.assessment||job.kind==='baseline'&&run.baseline&&run.baseline.assessment||{};
    }
    var native=optimizeEditorAdapter.isV9,cache=trainingGainCache&&trainingGainCache.id===run.id?trainingGainCache:null;
    if(native&&cache&&cache.error)parent.appendChild(element('p',cache.error,'muted-line'));
    var sortValues=[],columns=['Round / candidate','Type','Status','Started','Finished','Score'];
    if(native)columns.push('Gain');columns.push(native?'CAGR':'ADG','Drawdown','Actions');
    var table=reportTable(parent,columns,jobs.map(function(job){
      var measured=assessment(job),goals=measured.goals||[];
      function value(pattern){var goal=goals.find(function(item){return pattern.test(item.metric||(item.metrics||[])[0]||'');});return goal?goal.value:null;}
      var label=(job.round<0?'Unchanged start':'Loop '+(job.round+1))+' · '+(job.candidate_id||job.name);
      var growth=value(optimizeEditorAdapter.isV9?/^cagr_fraction_strategy_equity$/:/^adg/),drawdown=value(/drawdown/);
      // Keep native precision and chronology; localized labels are display only.
      var gain=cache&&cache.values.get(job.operation),raw=[[sortNumber(job.round),sortText(job.candidate_id||job.name)],sortText(job.kind),sortText(job.display_status||job.status),job.run_started_at?sortNumber(job.run_started_at):null,job.ended_at?sortNumber(job.ended_at):null,sortNumber(measured.score)];
      var cells=[label,job.kind,job.display_status||job.status,dateText(job.run_started_at),dateText(job.ended_at),numeric(measured.score)];
      if(native){raw.push(sortNumber(gain&&gain.gain));cells.push(observerValue(gain&&gain.gain,'gain'));}
      raw.push(sortNumber(growth),sortNumber(drawdown),null);sortValues.push(raw);
      return cells.concat([observerValue(growth,native?'cagr':'adg'),observerValue(drawdown,'drawdown'),'']);
    }),sortValues);
    Array.from(table.tBodies[0].rows).forEach(function(line){var job=jobs[Number(line.dataset.reportIndex)],actions=line.cells[line.cells.length-1];nativeLogButton(actions,run,[job]);backtestButton(actions,run,job);editBacktestButton(actions,run,job);});
    if(round!=null)jobs.forEach(function(job){var measured=assessment(job);if(measured.goals){parent.appendChild(element('h4',job.candidate_id||job.name));goalTable(parent,measured.goals.map(function(goal){return Object.assign({},goal,{metrics:goal.metric?[goal.metric]:goal.metrics||[]});}));}});
  }
  function backtestButton(parent,run,job){
    if(!job.log_available)return;
    var key=run.id+':'+job.operation;
    var control=button(parent,'Results',async function(){
      if(resultsFlight)return;
      select(run.id);
      var started=performance.now(),flight={key:key,controller:new AbortController()};resultsFlight=flight;
      control.disabled=true;control.textContent='Opening…';control.setAttribute('aria-busy','true');
      // select() redraws the report, so control can already be detached.
      document.querySelectorAll('[data-loop-result]').forEach(function(node){
        node.disabled=true;if(node.dataset.loopResult===key){node.textContent='Opening…';node.setAttribute('aria-busy','true');}
      });
      if(typeof reportBody!=='undefined'&&reportBody){var oldError=reportBody.querySelector('[data-loop-results-error]');if(oldError)oldError.remove();}
      var token=++resultsGeneration,navigation=state.navigationSeq,panel=state.panel,view=[reportView,reportRound,reportTab].join(':');
      function current(){return !stopped&& token ===resultsGeneration&&navigation===state.navigationSeq&&panel===state.panel&&selected===run.id&&view===[reportView,reportRound,reportTab].join(':');}
      try{
        var target=await request('/'+run.id+'/log-target?operation='+encodeURIComponent(job.operation),null,null,{signal:flight.controller.signal,timeout:10000});
        navigationTiming('target',started);
        if(!current())return;
        var origin=new URL(location.href),url=new URL(origin);
        url.pathname=url.pathname.replace(/\/optimize-(v[89])\/main_page$/, '/backtest-$1/main_page');url.search='';url.hash='';
        url.searchParams.set('panel','results');url.searchParams.set('result_filter',target.name);url.searchParams.set('result_compare','1');
        var back=new URL(origin);back.search='';
        ['loop_id','loop_view','loop_cycle','loop_tab','loop_variant','loop_compare','loop_log_run','loop_log'].forEach(function(key){if(origin.searchParams.has(key))back.searchParams.set(key,origin.searchParams.get(key));});
        back.hash=panel;url.searchParams.set('loop_return',back.pathname+back.search+back.hash);leaveForBacktest(url,back);
      }catch(exc){if(current()&&exc.name!=='AbortError'){
        error(exc);
        if(typeof reportBody!=='undefined'&&reportBody&&reportOverlay.classList.contains('is-open')){
          var notice=element('p',exc.message||'Could not open backtest results.','loop-error');
          notice.dataset.loopResultsError='';notice.setAttribute('role','status');reportBody.prepend(notice);
        }
      }}
      finally{
        if(resultsFlight===flight){resultsFlight=null;document.querySelectorAll('[data-loop-result]').forEach(function(node){node.disabled=false;node.textContent='Results';node.removeAttribute('aria-busy');});}
      }
    });control.className='act-btn loop-open';control.dataset.loopResult=key;
    if(resultsFlight){control.disabled=true;if(resultsFlight.key===key){control.textContent='Opening…';control.setAttribute('aria-busy','true');}}
  }
  function canContinueRound(cycle){return !!cycle.winner_operation&&(cycle.observations||[]).some(function(item){return item.assessment&&item.assessment.comparable!==false&&item.assessment.simulation_complete!==false;});}
  function continueButton(parent,run,round){
    var control=button(parent,'Continue',function(){select(run.id);openReport(round==null?'run':'cycle',round==null?0:round,'overview');var count=reportBody.querySelector('input[aria-label="Additional optimizer runs"]');if(count){count.focus();count.scrollIntoView({block:'nearest'});}});control.className='act-btn loop-open';control.title=round==null?'Continue from the best exact comparison with 5, 10 or a custom number of runs.':'Continue from this round with 5, 10 or a custom number of runs.';
  }
  var continueRounds=5,continueHoursByRun=new Map(),continuing=false,continuationBusyReset,continuationTimer=null,continuationTick=null;
  function continuationControls(parent,row,round,key,rebaseline){
    var form=element('div');form.dataset.continuationKey=key;parent.appendChild(form);
    var actions=element('div',undefined,'panel-toolbar');actions.appendChild(element('span',rebaseline?'Re-baseline retained optimizer candidates':round==null?'Continue from best exact comparison':'Continue from this round’s best exact comparison'));
    var count=element('input');count.type='number';count.min='1';count.max='200';count.required=true;count.value=continueRounds;count.className='panel-input';count.style.width='90px';count.setAttribute('aria-label','Additional optimizer runs');count.oninput=function(){continueRounds=count.value;};actions.appendChild(count);
    var presets=[5,10].map(function(n){return button(actions,String(n)+' more',function(){continueRounds=n;count.value=n;});});
    var hoursLabel=element('label');hoursLabel.className='panel-toolbar';hoursLabel.style.marginBottom='0';
    var hoursText=element('span','Hours');hoursText.dataset.tip='Fresh total time allowance for the linked run, including pauses. Current rental and budget limits still apply.';hoursLabel.appendChild(hoursText);
    var hours=element('input');hours.type='number';hours.min='0.1';hours.max='168';hours.step='any';hours.required=true;hours.className='panel-input';hours.style.width='90px';hours.setAttribute('aria-label','Continuation hours');
    var initialHours=Number((row.settings||{}).hours);initialHours=Number.isFinite(initialHours)&&initialHours>=0.1?Number(initialHours.toFixed(6)):24;
    hours.value=continueHoursByRun.has(row.id)?continueHoursByRun.get(row.id):String(initialHours);hours.oninput=function(){continueHoursByRun.set(row.id,hours.value);};hoursLabel.appendChild(hours);actions.appendChild(hoursLabel);
    var status=element('p','','muted-line');status.setAttribute('role','status');status.hidden=true;
    function busy(value){action.disabled=value;count.disabled=value;hours.disabled=value;presets.forEach(function(control){control.disabled=value;});action.textContent=value?(rebaseline?'Preparing…':'Starting…'):rebaseline?'Re-baseline & Validate':'Continue';form.setAttribute('aria-busy',String(value));}
    continuationBusyReset=function(){busy(false);};
    var action=button(actions,rebaseline?'Re-baseline & Validate':'Continue',async function(){
      if(continuing||!count.reportValidity()||!hours.reportValidity())return;
      var rounds=Number(count.value),navigation=state.navigationSeq,previousSelection=selected,started=performance.now(),step='Checking selected AI model…';continuing=true;busy(true);status.hidden=false;status.className='muted-line';
      function current(){return navigation===state.navigationSeq&&previousSelection===selected&&form.isConnected&&reportOverlay.classList.contains('is-open');}
      continuationTick=function(){status.textContent=step+(rebaseline?' · '+Math.floor((performance.now()-started)/1000)+'s':'');};continuationTick();if(rebaseline)continuationTimer=setInterval(continuationTick,1000);
      try{var ai=await PBGuiAI.ensureSelection(),payload={rounds:rounds,hours:Number(hours.value),round:round,selection:ai,authorization:true};
        if(rebaseline){
          step='Reading retained candidates and verifying current inputs…';continuationTick();
          var preview=await request('/'+row.id+'/rebaseline-preview',Object.assign({},payload,{authorization:false}),null,{readOnly:true,timeout:180000});
          if(!current())return;
          var accepted=await PBGuiDialogs.confirm({title:'Re-baseline and validate retained candidates?',
            message:'Create a new queued run with '+preview.candidate_count+' retained candidates, '+preview.settings.max_rounds+' rounds, '+preview.settings.hours+' hours and '+preview.settings.max_validations+' validation backtests? PB9 commit: '+preview.source_commit+'. A fresh baseline and candidate validation are required. Previous metrics remain historical; the original run and reports are preserved. Existing AI limits apply. Start Selected is a separate action.',confirmText:'Queue re-baseline'});
          if(!accepted||!current()){status.textContent='Re-baseline cancelled. No run was queued.';return;}
          step='Preparing the reviewed recovery run…';continuationTick();payload.preview_digest=preview.preview_digest;
        }else{step='Starting the linked run…';continuationTick();}
        var result=await request('/'+row.id+(rebaseline?'/rebaseline':'/continue'),payload);
        if(current()){closeReport();selected=result.id;selectedRuns=new Set([result.id]);expanded.add(result.id);persistWorkflow();var url=new URL(location.href);url.searchParams.set('loop_id',result.id);history.replaceState(null,'',url);selectPanel('loops-queue');}
        await poll();}
      catch(exc){status.className='loop-error';status.textContent=exc.message;error(exc);}
      finally{clearInterval(continuationTimer);continuationTimer=null;continuationTick=null;continuing=false;busy(false);continuationBusyReset();}
    });action.dataset.continuationAction='';busy(continuing);form.appendChild(actions);
    form.appendChild(element('p',rebaseline?'New linked Queue entry · fresh baseline before candidate validation.':'New linked run · existing goals and rental limits.','muted-line'));form.appendChild(status);
  }
  function failureReason(row){return (row.failure||{}).reason||row.reason||row.last_error||'Failure reason was not recorded for this older run. See PBGui.log.';}
  function terminationReport(parent,row){
    var failure=row.failure||{},settings=row.settings||{},stage=failure.stage||failure.phase||row.phase;
    var stages={interpret:'Goal interpretation',bootstrap:'Initial evaluation',baseline:'Starting baseline backtest',optimize:'Optimization',select:'Candidate selection',validate:'Comparison backtests',evaluate:'Cycle evaluation',holdout:'Final holdout'};
    parent.appendChild(element('h4','Termination details'));
    var fields=[['Reason',failureReason(row)],['Failed at',failure.at?dateText(failure.at):'Not recorded'],['Step',stages[stage]||stage||'Not recorded'],['Round',(failure.round==null?row.round:failure.round)==null?'Not recorded':'Loop '+((failure.round==null?row.round:failure.round)+1)],['Error type',failure.error_type||'Not recorded'],['AI provider',failure.provider||settings.provider||'Not recorded'],['AI model',failure.model||settings.model||'Not recorded'],['Reasoning',failure.effort||settings.effort||'Not recorded'],['Request attempts',failure.attempts==null?'Not recorded':failure.attempts]];
    if(failure.detail&&failure.detail!==failureReason(row))fields.push(['Error detail',failure.detail]);
    reportTable(parent,['Field','Value'],fields);
    if(failure.history&&failure.history.length){parent.appendChild(element('h4','Failed request attempts'));reportTable(parent,['Attempt','Failed at','Error','Next retry pause'],failure.history.map(function(item){return [item.attempt,dateText(item.at),item.error,item.retry_delay==null?'No further retry':item.retry_delay+' seconds'];}));}
  }
  function optimizerResearchSummary(parent,row){
    if(row.optimizer_research_version!==1)return;
    parent.appendChild(element('h4','Optimizer settings for deep search'));
    var assessment=row.optimizer_assessment;
    if(!assessment){parent.appendChild(element('p','Waiting for independent training measurements.','muted-line'));return;}
    var groups=assessment.groups||[],recommendations=assessment.recommendations||[];
    reportTable(parent,['Rank / settings','Trials','Qualified / completed','Technical failures','Metric coverage','Successful trials','Work budget','Measured search quality','Uncertainty'],recommendations.map(function(item,index){
      var group=groups.find(function(value){return (value.operations||[]).includes(item.operation);})||{};
      var values=(group.distribution||[]).map(function(value,i){var criterion=(assessment.criteria||[])[i]||{};return criterion.metric+' ('+criterion.reducer+'): '+Number(value.mean).toPrecision(6)+' · range '+Number(value.min).toPrecision(6)+'–'+Number(value.max).toPrecision(6);}).join('; ');
      var work=group.budget||{},native=OPTIMIZE_VERSION==='v9',rate=group.successful_trial_rate==null?group.successful_seed_rate:group.successful_trial_rate;
      var unit=work.mode==='hours'?'hours':native?'evaluations':work.mode==='proxy'?'proxy evaluations':'iterations';
      return [(index+1)+' · '+item.operation.slice(0,8),String(group.trial_count||0),String(group.qualified_count||0)+' / '+(group.validated_count||0),String(group.technical_failure_count||0),group.measurement_coverage==null?'Unavailable':(100*group.measurement_coverage).toFixed(0)+'%',rate==null?'Unavailable':(100*rate).toFixed(0)+'%',work.value==null?'Unavailable':String(work.value)+' '+unit,values||'Unavailable',group.uncertainty||'Unavailable'];
    }));
    parent.appendChild(element('p',assessment.reason,'loop-analysis'));
    recommendations.forEach(function(item,index){parent.appendChild(element('p',(index+1)+'. '+item.reason,'loop-analysis'));});
    if(recommendations.length)button(parent,'Download optimizer recommendations',async function(){
      try{var payload=await request('/'+row.id+'/optimizer-configs'),url=URL.createObjectURL(new Blob([JSON.stringify(payload,null,4)],{type:'application/json'})),link=element('a');link.href=url;link.download=(OPTIMIZE_VERSION==='v9'?'pb9':'pb8')+'-optimizer-recommendations-'+row.id+'.json';link.click();setTimeout(function(){URL.revokeObjectURL(url);},1000);}catch(exc){error(exc);}
    });
  }
  function resultSummary(parent,row){
    optimizerResearchSummary(parent,row);
    if(row.decision_repair&&row.decision_repair.active)reportTable(parent,['Recovery','Details'],[['Automatic proposal correction',row.decision_repair.error],['Next attempt',dateText(row.decision_repair.retry_at)]]);
    if(row.validation_recovery&&row.validation_recovery.active)reportTable(parent,['Recovery','Details'],[['Automatic CPU validation recovery',row.validation_recovery.error],['Attempts',row.validation_recovery.attempts],['Next retry',dateText(row.validation_recovery.retry_at)]]);
    var best=row.best,baseline=row.baseline,assessment=best&&best.assessment;
    var finalAssessment=row.final_validation&&row.final_validation[0]&&row.final_validation[0].assessment;
    var confirmation=row.status==='completed'?'Confirmed':row.final_validation&&row.final_validation.length?'Unconfirmed — inspect holdout goals':'Not confirmed';
    if(row.status==='completed'&&finalAssessment&&finalAssessment.confirmation_source==='observer_holdout')confirmation=(finalAssessment.goals||[]).some(function(goal){return goal.requirement;})?'Holdout checked · numeric targets met':'Holdout checked';
    var backgroundReports=row.final_holdout_policy==='observer_only'||row.final_validation_status==='observer_only';
    if(backgroundReports)confirmation='Independent background backtests';
    if(row.holdout_retryable)button(parent,'Retry unchanged final holdout',async function(){try{await request('/'+row.id+'/retry-holdout',{});await poll();}catch(exc){error(exc);}});
    reportTable(parent,['Outcome','Details'],[[row.ended?'Search stopped':'Search status',row.ended?(row.status==='failed'?failureReason(row):row.stop_reason||row.reason||row.status):row.status==='paused'?(row.ai_pause||{}).message||row.status:row.status],['Best comparison',best?'Round '+(best.round==null?'unknown':best.round+1)+' · '+(best.candidate_id||'Selected'):'None'],['Hard numeric targets',assessment?(assessment.hard_targets_met===false?'Violated':assessment.hard_targets_met===true?'Met':'See goal evidence'):'Unknown'],[backgroundReports?'User evaluation':'Final confirmation',confirmation],['Start comparison',baseline?'Exact baseline recorded':'Not recorded for this older run']]);
    if(best){reportTable(parent,['Goal / metric','Unchanged start','Best comparison','Change vs start'],assessment.goals.map(function(goal){var initial=baseline&&(baseline.assessment.goals||[]).find(function(item){return item.goal===goal.goal&&item.metric===goal.metric;});return [goal.goal+' · '+goal.metric,metricValue(initial&&initial.value,goal),metricValue(goal.value,goal),initial&&initial.value!=null?metricValue(goal.value-initial.value,goal):'Unknown'];}));}
    if(row.final_validation&&row.final_validation.length){parent.appendChild(element('h4','Final holdout'));row.final_validation.forEach(function(item){goalTable(parent,item.assessment.goals||[]);});}
    (row.jev_answers||[]).forEach(function(answer){parent.appendChild(element('p',typeof answer==='string'?answer:JSON.stringify(answer),'loop-analysis'));});
    if(row.settings.run_limit_mode==='proxy')parent.appendChild(element('p','Proxy stopping is supervised from native progress. An already dispatched GPU batch can finish beyond the requested threshold.','muted-line'));
  }
  function render() { renderWorkflow(); updateReport(); }
  function tableSelection(line, key, getSelection, repaint, changed, additive) {
    line.tabIndex=0;line.classList.toggle('selected',getSelection().has(key));line.setAttribute('aria-selected',String(getSelection().has(key)));
    function paint(){var selection=getSelection();line.closest('table').querySelectorAll('tr[data-selection]').forEach(function(row){row.classList.toggle('selected',selection.has(row.dataset.selection));row.setAttribute('aria-selected',String(selection.has(row.dataset.selection)));});if(changed)changed();}
    function pick(event){var table=line.closest('table');if(event.type==='click'&&table.dataset.dragged==='1'){delete table.dataset.dragged;repaint();return;}if(event.target.closest('button'))return;var selection=getSelection();if(!additive&&!event.ctrlKey&&!event.metaKey)selection.clear();if(additive||event.ctrlKey||event.metaKey){if(selection.has(key))selection.delete(key);else selection.add(key);}else selection.add(key);persistWorkflow();paint();repaint();}
    line.addEventListener('click',pick);line.addEventListener('keydown',function(event){if(event.key===' '){event.preventDefault();pick(event);}});
    line.addEventListener('pointerdown',function(event){if(event.button!==0||event.target.closest('button'))return;var table=line.closest('table'),selection=getSelection(),lines=Array.from(table.querySelectorAll('tbody tr[data-selection]'));delete table.dataset.dragged;table.dataset.selecting='1';table._loop_range={from:lines.indexOf(line),baseline:new Set(additive||event.ctrlKey||event.metaKey?selection:[]),remove:(additive||event.ctrlKey||event.metaKey)&&selection.has(key)};});
    line.addEventListener('pointerenter',function(){var table=line.closest('table'),range=table._loop_range;if(table.dataset.selecting==='1'&&range){table.dataset.dragged='1';var selection=getSelection(),lines=Array.from(table.querySelectorAll('tbody tr[data-selection]')),to=lines.indexOf(line);selection.clear();range.baseline.forEach(function(value){selection.add(value);});lines.slice(Math.min(range.from,to),Math.max(range.from,to)+1).forEach(function(row){if(range.remove)selection.delete(row.dataset.selection);else selection.add(row.dataset.selection);});persistWorkflow();paint();}});
    line.dataset.selection=key;
  }
  var configColumns = [
    ['name','Name'],['config_name','Starting config'],['execution','Execution'],['updated_at','Updated']
  ];
  var runColumns = [
    ['name','Name / round / job'],['status','Status'],['execution','Execution'],['duration','Duration'],
    ['backtests','Backtests'],['metrics','Comparison metrics · Δ prior round'],['selection','AI selection'],
    ['decision','Decision'],['created_at','Created'],['holdout','Holdout gain / DD'],['full_range','Full range gain / DD']
  ];
  var sortCollator = new Intl.Collator('en', {numeric:true, sensitivity:'base'});
  function tableSort(panel) {
    var columns=panel==='config'?configColumns:runColumns, fallback=panel==='config'?'updated_at':'created_at';
    var saved=workflow[panel+'_sort'];
    if(!saved||!columns.some(function(column){return column[0]===saved.key;})||!['asc','desc'].includes(saved.direction)) {
      saved={key:fallback,direction:'desc'};workflow[panel+'_sort']=saved;
    }
    return saved;
  }
  function sortNumber(value) { return typeof value==='number'&&Number.isFinite(value)?value:null; }
  function sortText(value) { return typeof value==='string'&&value.trim()?value:null; }
  function compareSortValue(a,b,direction) {
    // Missing values stay last in both directions, including inside composite keys.
    if(a==null||b==null)return a==null?(b==null?0:1):-1;
    if(Array.isArray(a)&&Array.isArray(b)) {
      for(var index=0;index<Math.max(a.length,b.length);index++) {
        var compared=compareSortValue(a[index],b[index],direction);if(compared)return compared;
      }
      return 0;
    }
    var result=typeof a===typeof b?(typeof a==='number'?a-b:sortCollator.compare(a,b)):(typeof a==='number'?-1:1);
    return direction==='desc'?-result:result;
  }
  function sortedDisplay(items,sort,value) {
    return items.map(function(item,index){return {item:item,index:index,value:value(item)};}).sort(function(a,b){
      return compareSortValue(a.value,b.value,sort.direction)||a.index-b.index;
    }).map(function(entry){return entry.item;});
  }
  function goalSortValue(goals,reference,complete) {
    var values=(goals||[]).filter(function(goal){return goal.metric||(goal.metrics||[]).length||goal.target!=null;}).map(function(goal){
      var metric=goal.metric||(goal.metrics||[])[0]||'',prior=(reference.goals||[]).find(function(other){return other.goal===goal.goal&&(other.metric||(other.metrics||[])[0]||'')===metric;});
      return [String(goal.goal||'')+':'+metric,sortNumber(goal.value),complete&&prior&&sortNumber(prior.value)!=null&&sortNumber(goal.value)!=null?goal.value-prior.value:null];
    });
    values=sortedDisplay(values,{direction:'asc'},function(value){return value[0];});
    return values.length?values:null;
  }
  function observerSortValue(run,round,kind,specificJob) {
    var job=specificJob||selectedObserver(run,round,kind);
    if(!job||!['complete','completed'].includes(job.status)||!job.simulation_complete||job.report_done===false)return null;
    var values=[sortNumber((job.metrics||{}).gain),sortNumber((job.metrics||{}).drawdown)];
    return values.some(function(value){return value!=null;})?values:null;
  }
  function jobCreated(job) { return sortNumber(job.created_at) ?? sortNumber(job.run_started_at) ?? sortNumber(job.started_at); }
  function cycleCreated(run,cycle) {
    var times=run.jobs.concat(run.observer_jobs||[]).filter(function(job){return job.round===cycle.round;}).map(jobCreated).filter(function(value){return value!=null;});
    return [sortNumber(cycle.started_at) ?? (times.length?Math.min.apply(null,times):null),sortNumber(cycle.round)];
  }
  function runDuration(run,now) {
    return run.deadline==null?null:(run.ended?Math.max.apply(null,run.jobs.map(function(job){return job.ended_at||run.created_at;})):(now==null?Date.now()/1000:now))-(run.started_at||run.created_at);
  }
  function runSortValue(run,cycles,cycle,job,name,key,now) {
    var latest=cycles.filter(function(item){return item.ai_evaluated||item.score!=null;}).slice(-1)[0];
    var summary=cycle||cycles.find(function(item){return run.best&&item.round===run.best.round;})||latest;
    var round=cycle?cycle.round:latest?latest.round:-1, observer=job&&job.kind.startsWith('observer_');
    if(key==='name')return sortText(name);
    if(key==='status')return sortText(job?(job.display_status||job.status):cycle?cycle.status:run.status);
    if(key==='execution')return cycle&&!job?null:executionName(job?(observer?'cpu':job.execution||(job.kind==='optimizer'?run.settings.execution:'cpu')):run.settings.execution);
    if(key==='duration'){
      if(job && (job.kind==='validation'||job.kind==='holdout'||job.kind==='baseline') && job.run_started_at)
        return sortNumber((job.ended_at||now)-job.run_started_at);
      return sortNumber(job?(job.ended_at&&(observer?job.run_started_at:job.created_at)?job.ended_at-(observer?job.run_started_at:job.created_at):null):cycle?cycle.duration_seconds:runDuration(run,now));
    }
    if(key==='created_at')return job?jobCreated(job):cycle?cycleCreated(run,cycle):sortNumber(run.created_at);
    if(key==='holdout'||key==='full_range')return job?(observer&&job.kind===(key==='holdout'?'observer_holdout':'observer_full_range')?observerSortValue(run,round,job.kind,job):null):observerSortValue(run,round,key==='holdout'?'observer_holdout':'observer_full_range');
    if(job) {
      var observation=cycle&&(cycle.observations||[]).find(function(item){return item.operation===job.operation;});
      return key==='metrics'&&observation&&observation.assessment?goalSortValue(observation.assessment.goals,comparisonReference(run,cycles,cycle),observation.assessment.comparable!==false&&observation.assessment.simulation_complete!==false):null;
    }
    if(key==='backtests') {
      var checks=run.jobs.filter(function(item){return item.kind!=='optimizer';});
      return cycle?[sortNumber(cycle.completed_backtests),sortNumber(cycle.backtests)]:[checks.filter(function(item){return ['complete','completed'].includes(item.status);}).length,checks.length];
    }
    if(key==='metrics')return summary?goalSortValue(summary.goals,comparisonReference(run,cycles,summary),completeComparison(summary)):null;
    if(key==='selection')return cycle?(cycle.ai_evaluated?(cycle.winner_candidate_id||'No qualified winner'):sortNumber(cycle.score)):run.best?(run.best.candidate_id||'Selected'):null;
    if(key==='decision')return cycle?(cycle.ai_evaluated?'View analysis':completeComparison(cycle)?sortNumber(cycle.score_delta):null):null;
    return null;
  }
  function captureTableState(host) {
    var scroll=host.querySelector('.loop-table-scroll'),active=document.activeElement,inside=active&&host.contains(active);
    var row=inside&&active.closest('tr[data-key],tr[data-selection]');
    return {left:scroll?scroll.scrollLeft:0,top:scroll?scroll.scrollTop:0,parentTop:host.parentNode.scrollTop,
      sort:inside&&active.dataset.sort,key:row&&(row.dataset.key||row.dataset.selection),
      control:row?Array.from(row.querySelectorAll('button,a,input,select,textarea')).indexOf(active):-1};
  }
  function restoreTableState(host,saved) {
    var scroll=host.querySelector('.loop-table-scroll');if(scroll){scroll.scrollLeft=saved.left;scroll.scrollTop=saved.top;}
    var target=saved.sort?Array.from(host.querySelectorAll('[data-sort]')).find(function(node){return node.dataset.sort===saved.sort;}):null;
    if(saved.key){var row=Array.from(host.querySelectorAll('tr[data-key],tr[data-selection]')).find(function(node){return (node.dataset.key||node.dataset.selection)===saved.key;});if(row)target=saved.control<0?row:row.querySelectorAll('button,a,input,select,textarea')[saved.control];}
    if(target)target.focus({preventScroll:true});host.parentNode.scrollTop=saved.parentTop;
  }
  function tableShell(parent, columns, panel) {
    var sort=tableSort(panel),wrap=element('div',undefined,'loop-table-scroll'),table=element('table',undefined,'tbl loop-table');
    var head=element('thead'),line=element('tr');
    columns.forEach(function(column){
      var active=sort.key===column[0],cell=element('th');cell.setAttribute('scope','col');cell.setAttribute('aria-sort',active?(sort.direction==='asc'?'ascending':'descending'):'none');
      var control=button(cell,column[1]+(active?(sort.direction==='asc'?' ↑':' ↓'):''),function(){
        workflow[panel+'_sort']={key:column[0],direction:active?(sort.direction==='asc'?'desc':'asc'):(['created_at','updated_at','duration'].includes(column[0])?'desc':'asc')};
        persistWorkflow();renderWorkflow();
      });control.className='loop-sort';control.dataset.sort=column[0];line.appendChild(cell);
    });
    head.appendChild(line);table.appendChild(head);var body=element('tbody');table.appendChild(body);wrap.appendChild(table);parent.appendChild(wrap);return body;
  }
  function disclosure(cell,key,callback) {var toggle=button(cell,expanded.has(key)?'▾':'▸',function(){if(expanded.has(key))expanded.delete(key);else expanded.add(key);persistWorkflow();callback();});toggle.className='act-btn loop-disclosure';toggle.setAttribute('aria-expanded',String(expanded.has(key)));toggle.setAttribute('aria-label',(expanded.has(key)?'Collapse ':'Expand ')+(cell.firstChild.textContent||'group'));}
  function renderWorkflow() {
    if(!root)return;
    showMessages();
    ['config','queue','results'].forEach(function(kind){byId('nav-count-'+kind).textContent=String(kind==='config'?definitions.length:rows.filter(function(row){return kind==='results'?row.ended:!row.ended;}).length);});
    renderConfigurations();renderRunTree('loops-queue',false);renderRunTree('loops-results',true);renderKnowledge();syncContext();renderRental();
  }
  function rentalRun() {
    var active=rows.filter(function(row){return !row.ended && row.settings.execution==='vast';});
    var chosen=active.filter(function(row){return selectedRuns.has(row.id);});
    return chosen.length===1?chosen[0]:!selectedRuns.size&&active.length===1?active[0]:null;
  }
  function renderRental() {
    var panel=byId('rental');if(!panel)return;
    var run=rentalRun();panel.hidden=!run;if(!run)return;
    var data=rentalSnapshots.get(run.id),rental=data&&data.rental;
    var summary=byId('rental-summary'),status=byId('rental-status'),extend=byId('rental-extend');
    summary.textContent='Rental · '+run.name;
    var replace=byId('rental-replace');
    if(replace){replace.disabled=rentalBusy||!rental||!!run.gpu_replacement||!['running','paused'].includes(run.status)||run.phase!=='optimize';}
    status.textContent=data&&data.error?data.error:!data?'Loading rental…':!rental?'No active rental is bound to this loop.':
      'Remaining '+duration(Math.max(0,rental.deadline-Date.now()/1000))+' · Rental ends '+dateText(rental.deadline)+
      ' · Loop ends '+dateText(rental.loop_deadline)+' · Budget $'+Number(rental.budget_usd).toFixed(2)+
      ' · $'+Number(rental.price_hour_usd).toFixed(4)+'/hour'+
      (rental.pending?' · Awaiting worker confirmation…':'')+(rental.error?' · '+rental.error:'');
    if(run.gpu_replacement)status.textContent='GPU replacement · '+run.gpu_replacement.step+' · '+run.gpu_replacement.reason;
    var watchdog=run.startup_watchdog,watchStatus=byId('startup-status');
    if(watchStatus){watchStatus.hidden=!watchdog||!watchdog.enabled;watchStatus.textContent=watchdog&&watchdog.enabled?'Startup replacements '+watchdog.used+'/'+watchdog.limit+' · '+(watchdog.reason||'Enabled; no stalled image download')+(watchdog.stalled_seconds?' · No progress '+duration(watchdog.stalled_seconds):''):'';}
    extend.disabled=rentalBusy||!rental||!rental.can_extend||rental.pending||!!run.gpu_replacement;
    if(rental){extend.textContent=rental.loop_deadline+Number(byId('rental-minutes').value)*60<=rental.deadline?'Extend loop':'Extend rental & loop';extend.title='Use existing rental time first; extend the rental only when needed. Latest budget-limited rental end: '+dateText(rental.maximum_deadline);}
    var budget=byId('rental-budget'),save=byId('rental-budget-save'),cost=byId('rental-cost');
    save.disabled=rentalBusy||!rental||!rental.can_edit_budget||rental.pending||!!run.gpu_replacement;
    if(!rental){cost.textContent='';return;}
    var key=run.id+':'+rental.worker_id;
    if(rentalBudgetKey!==key||budget.value===budget.defaultValue||Number(budget.value)===rental.budget_usd){budget.value=String(rental.budget_usd);budget.defaultValue=budget.value;}
    rentalBudgetKey=key;
    var billing=rental.billing;
    cost.textContent=billing&&billing.amount_usd!=null?'Spent on this rental: $'+Number(billing.amount_usd).toFixed(4)+
      ' (Vast'+(billing.reported_at?' · updated '+dateText(billing.reported_at):'')+(billing.error?' · last reported; billing update unavailable':'')+')':
      'Estimated compute: $'+Number(rental.estimated_compute_usd||0).toFixed(4)+' (transfers excluded; Vast billing '+(billing&&billing.error?'unavailable':'pending')+')';
  }
  function refreshRentalBilling(run,rental) {
    if(!rental)return;
    var key=run.id+':'+rental.worker_id;
    if(rentalBillingKey!==key){if(rentalBillingRequest)rentalBillingRequest.abort();rentalBillingGeneration++;rentalBillingKey=key;rentalBillingChecked=0;}
    if(Date.now()-rentalBillingChecked<60000)return;
    rentalBillingChecked=Date.now();var token=++rentalBillingGeneration;
    var controller=new AbortController();rentalBillingRequest=controller;
    fetch(base+'/'+run.id+'/rental/charges',{credentials:'same-origin',cache:'no-store',signal:controller.signal})
      .then(function(response){if(!response.ok)throw new Error('Billing unavailable');return response.json();})
      .then(function(result){
        if(stopped||token!==rentalBillingGeneration||result.worker_id!==rental.worker_id)return;
        var data=rentalSnapshots.get(run.id);
        if(data&&data.rental&&data.rental.worker_id===result.worker_id&&
          Number((result.billing||{}).reported_at||0)>=Number((data.rental.billing||{}).reported_at||0)){data.rental.billing=result.billing;renderRental();}
      }).catch(function(exc){
        if(exc.name==='AbortError'||stopped||token!==rentalBillingGeneration)return;
        var data=rentalSnapshots.get(run.id);
        if(data&&data.rental&&data.rental.worker_id===rental.worker_id){data.rental.billing=Object.assign({},data.rental.billing||{},{error:'Billing update unavailable'});renderRental();}
      }).finally(function(){if(token===rentalBillingGeneration)rentalBillingRequest=null;});
  }
  async function saveRentalBudget() {
    var run=rentalRun(),data=run&&rentalSnapshots.get(run.id),rental=data&&data.rental;
    if(rentalBusy||!rental||!rental.can_edit_budget||rental.pending)return;
    var budget=Number(byId('rental-budget').value);
    if(!Number.isFinite(budget)||budget<.1||budget>100){error(new Error('Choose a budget between $0.10 and $100.00.'));return;}
    rentalBusy=true;renderRental();
    try{
      await request('/'+run.id+'/rental/budget',{worker_id:rental.worker_id,expected_deadline:rental.deadline,expected_budget_usd:rental.budget_usd,budget_usd:budget});
      rentalSnapshots.clear();rentalSnapshots.set(run.id,{rental:Object.assign({},rental,{pending:true})});uiError='';await poll();
    }catch(exc){error(exc);}finally{rentalBusy=false;renderRental();}
  }
  async function extendRental() {
    var run=rentalRun(),data=run&&rentalSnapshots.get(run.id),rental=data&&data.rental;
    if(rentalBusy||!rental||!rental.can_extend||rental.pending)return;
    var minutes=Number(byId('rental-minutes').value);
    if(!Number.isInteger(minutes)||minutes<1||minutes>168*60){error(new Error('Enter whole minutes within the 168-hour Loop allowance.'));return;}
    rentalBusy=true;renderRental();
    try{
      await request('/'+run.id+'/rental/extend',{worker_id:rental.worker_id,expected_deadline:rental.deadline,
        expected_loop_deadline:rental.loop_deadline,minutes:minutes});
      rentalSnapshots.clear();rentalSnapshots.set(run.id,{rental:Object.assign({},rental,{pending:true})});uiError='';
      await poll();
    }catch(exc){error(exc);}finally{rentalBusy=false;renderRental();}
  }
  function renderKnowledge(){
    var host=document.getElementById('loop-knowledge-list');if(!host)return;
    byId('nav-count-knowledge').textContent=knowledgeLoaded?String(knowledgeEntries.length):'—';
    var message=byId('knowledge-status');message.textContent=knowledgeError||(!knowledgeLoaded?'Loading findings…':'');message.className=knowledgeError?'loop-error':'muted-line';
    var query=(workflow.knowledge_filter||'').toLowerCase();
    var entries=knowledgeEntries.slice().reverse().filter(function(item){var source=rows.find(function(row){return row.id===item.loop;});return JSON.stringify([item.knowledge,item.hypothesis,item.coins,item.loop,source&&source.name,item.id,item.status]).toLowerCase().includes(query);});
    var signature=JSON.stringify([knowledgeLoaded,entries,rows.map(function(row){return [row.id,row.name,row.ended];})]);if(signature===knowledgeSignature)return;knowledgeSignature=signature;
    var kept=new Set(), cursor=host.firstElementChild, scroll=document.getElementById('panel-loops-knowledge').scrollTop;
    entries.forEach(function(item){
      var key=String(item.id), run=rows.find(function(row){return row.id===item.loop;}), entrySignature=JSON.stringify([item,run&&[run.name,run.ended]]), node=Array.from(host.children).find(function(child){return child.dataset.evidenceId===key;});
      if(!node||node.dataset.signature!==entrySignature){
        var previous=node;node=element('article',undefined,'loop-knowledge-entry');node.dataset.evidenceId=key;node.dataset.signature=entrySignature;
        var title=item.id&&item.id.endsWith(':bootstrap')?'Starting evaluation':/\:round:\d+$/.test(item.id||'')?'Loop '+(Number(item.id.split(':').pop())+1):'Run finding';
        node.appendChild(element('h3',(run?run.name:String(item.loop||'').slice(0,8))+' · '+title));
        var status={historical_optimizer_guidance:'Historical guidance',observed_exact:'Exact comparison',hypothesis:'Hypothesis',unconfirmed:'Unconfirmed',confirmed:'Confirmed'}[item.status]||item.status||'Not recorded';
        node.appendChild(element('p',dateText(item.created_at)+' · '+status+(item.superseded_by?' · Superseded':''),'muted-line'));
        node.appendChild(element('p',item.knowledge||'No finding text recorded.','loop-analysis'));
        var evidence=element('details',undefined,'loop-advanced');evidence.appendChild(element('summary','Evidence and source'));
        evidence.open=(workflow.knowledge_open||[]).includes(key);
        evidence.addEventListener('toggle',function(){var opened=new Set(workflow.knowledge_open||[]);if(evidence.open)opened.add(key);else opened.delete(key);workflow.knowledge_open=Array.from(opened);persistWorkflow();});
        var source=element('div',undefined,'panel-toolbar');
        source.appendChild(element('span','Source run: '+(run?run.name+' · ': '')+String(item.loop||'Not recorded')));
        if(run)button(source,'Open run',function(){select(run.id);selectPanel(run.ended?'loops-results':'loops-queue');openReport('run',0,'overview');});
        evidence.appendChild(source);
        if(item.hypothesis)evidence.appendChild(element('p',item.hypothesis,'loop-analysis'));
        reportTable(evidence,['Field','Value'],[['Evidence ID',key],['Coins',(item.coins||[]).join(', ')||'Inherited from config'],['Passivbot revision',(item.fingerprint||{}).pb8||'Not recorded'],['Comparison period',[(item.comparison||{}).start_date,(item.comparison||{}).end_date].filter(Boolean).join(' → ')||'Not recorded'],['Uncertainty',item.uncertainty||'Not recorded'],['Superseded by',item.superseded_by||'—']]);
        var observations=item.observations||[];
        if(observations.length)reportTable(evidence,['Backtest','Score','Numeric targets'],observations.map(function(obs){var assessment=obs.assessment||{};return [obs.operation||'Not recorded',numeric(assessment.score),assessment.hard_targets_met===true?'Met':assessment.hard_targets_met===false?'Violated':'Not recorded'];}));
        var raw=element('details',undefined,'loop-advanced');raw.appendChild(element('summary','Raw evidence'));raw.appendChild(element('pre',JSON.stringify(item,null,2)));evidence.appendChild(raw);node.appendChild(evidence);
        if(previous){if(cursor===previous)cursor=node;previous.replaceWith(node);}
      }
      kept.add(node);if(node!==cursor)host.insertBefore(node,cursor);else cursor=cursor.nextElementSibling;
    });
    Array.from(host.children).forEach(function(node){if(!kept.has(node))node.remove();});
    if(!entries.length&&knowledgeLoaded)host.appendChild(element('p',knowledgeEntries.length?'No matching findings.':'No saved findings yet.','muted-line'));
    document.getElementById('panel-loops-knowledge').scrollTop=scroll;
  }
  function renderConfigurations() {
    var host=byId('config-list');var sort=tableSort('config'),sig=JSON.stringify([definitions,workflow.config_filter,sort]);if(host.querySelector('table[data-selecting]'))return;if(host.dataset.signature===sig){host.querySelectorAll('tr[data-selection]').forEach(function(line){line.classList.toggle('selected',selectedDefinitions.has(line.dataset.selection));});return;}host.dataset.signature=sig;
    var saved=captureTableState(host);host.replaceChildren();var body=tableShell(host,configColumns,'config');
    var query=(workflow.config_filter || '').toLowerCase();sortedDisplay(definitions.filter(function(row){return !query || (row.name+' '+row.settings.config_name).toLowerCase().includes(query);}),sort,function(row){return sort.key==='updated_at'?sortNumber(row.updated_at):sortText(sort.key==='name'?row.name:sort.key==='execution'?executionName(row.settings.execution):row.settings.config_name);}).forEach(function(row){
      var line=element('tr');[row.name,row.settings.config_name,{cpu:'Local CPU',gpu:'Local GPU',vast:'Vast.ai'}[row.settings.execution],dateText(row.updated_at)].forEach(function(value){line.appendChild(element('td',value));});body.appendChild(line);
      tableSelection(line,row.name,function(){return selectedDefinitions;},renderWorkflow);line.addEventListener('dblclick',function(){openDefinition(row,false).catch(error);});line.addEventListener('keydown',function(event){if(event.key==='Enter')openDefinition(row,false).catch(error);});
    });
    if(!body.children.length){var line=element('tr'),cell=element('td','No loop configurations.');cell.colSpan=4;line.appendChild(cell);body.appendChild(line);}
    restoreTableState(host,saved);
  }
  function overviewActivity(cell,run) {
    if(run._detail_error)cell.appendChild(element('div',run._detail_error,'loop-error'));
    if(run.ended)return;
    var label=({queued:'Waiting to start',paused:'Paused',stopping:'Stopping owned jobs',replacing_gpu:'Replacing GPU · '+(run.gpu_replacement&&run.gpu_replacement.reason||run.reason||'Waiting for replacement capacity')})[run.status];
    if(!label)label=({interpret:'AI planning goals',bootstrap:'AI planning first experiment',baseline:'CPU checking baseline',optimize:run.settings.execution==='cpu'?'CPU optimizing':'GPU optimizing',select:'AI selecting candidates',validate:'CPU validating candidates',evaluate:'AI evaluating results',holdout:'CPU checking final holdout',observer_confirmation:'Completing final checks'})[run.phase];
    if(!label)return;
    var checks=(run.jobs||[]).filter(function(job){return job.round===run.round&&job.kind==='validation';});
    if(run.phase==='validate'&&checks.length)label+=' · '+checks.filter(function(job){return ['complete','completed'].includes(job.status);}).length+' / '+checks.length;
    cell.appendChild(element('div',label,'loop-activity muted-line'));
  }
  function overviewProxy(cell,jobs) {
    jobs.filter(function(job){return job.kind==='optimizer';}).forEach(function(job,index){
      var count=job.proxy_evaluations,limit=job.proxy_limit;
      var known=Number.isSafeInteger(count)&&count>=0,hasLimit=Number.isSafeInteger(limit)&&limit>0;
      var finished=['complete','completed','failed','error','cancelled','stopped'].includes(job.status);
      if(!known&&(!hasLimit||finished))return;
      var text='Proxy'+(jobs.length>1?' '+(index+1):'')+' '+(known?count.toLocaleString('en-US'):'—');
      if(hasLimit)text+=' / '+limit.toLocaleString('en-US')+(known?' · '+(count/limit*100).toLocaleString('en-US',{maximumFractionDigits:1})+'%':'');
      cell.appendChild(element('div',text,'loop-proxy-progress muted-line'));
    });
  }
  function backtestTimes(cell, job, now) {
    var start = job.run_started_at, end = job.ended_at;
    if (!job.created_at || (!start && end)) return;
    cell.replaceChildren();
    var wait = element('div', 'Wait ' + duration((start || now) - job.created_at), 'muted-line');
    cell.appendChild(wait);
    if (start) cell.appendChild(element('div', 'Run ' + duration((end || now) - start)));
    if (!end) {
      var clock = start ? cell.lastChild : wait;
      clock.dataset.backtestStart = String(start || job.created_at);
      clock.dataset.backtestLabel = start ? 'Run ' : 'Wait ';
    }
  }
  function renderRunTree(panel, ended) {
    var now=Date.now()/1000,host=document.getElementById(panel+'-table');var query=(workflow[panel+'_filter'] || '').toLowerCase(),status=workflow[panel+'_status'] || '';
    var visible=rows.filter(function(row){return !!row.ended===ended && (!query || ((row.name||row.settings.config_name)+' '+row.id).toLowerCase().includes(query)) && (!status || row.status===status);});
    var sort=tableSort(panel),sortValues=visible.map(function(run){var cycles=cycleRows(run);return [runSortValue(run,cycles,null,null,run.name||run.settings.config_name,sort.key,now),cycles.map(function(cycle){return runSortValue(run,cycles,cycle,null,'Loop '+(cycle.round+1),sort.key,now);})];});
    var sig=JSON.stringify([sort,sortValues,visible,Array.from(expanded)],function(key,value){return ['updated_at','duration_seconds'].includes(key)?undefined:value;});
    if(host.querySelector('table[data-selecting]'))return;
    if(host.dataset.signature===sig){
      host.querySelectorAll('[data-backtest-start]').forEach(function(clock){
        clock.textContent=clock.dataset.backtestLabel+duration(now-Number(clock.dataset.backtestStart));
      });
      host.querySelectorAll('tr[data-key]').forEach(function(line){line.classList.toggle('selected',selectedRuns.has(line.dataset.selection));line.classList.toggle('is-selected',line.dataset.key===workflow.focus && !line.dataset.selection);});host.querySelectorAll('[data-clock]').forEach(function(clock){var pair=clock.dataset.clock.split(':'),row=rows.find(function(row){return row.id===pair[0];}),cycle=row && cycleRows(row).find(function(cycle){return cycle.round===Number(pair[1]);});if(cycle)clock.textContent=duration(cycle.duration_seconds);});return;}host.dataset.signature=sig;var saved=captureTableState(host);host.replaceChildren();
    var body=tableShell(host,runColumns,panel);
    function line(values, depth, key, report) {values=values.slice();values.splice(5,0,'');var row=element('tr');values.forEach(function(value,index){var cell=element('td',String(value==null?'—':value));if(index===0)cell.style.paddingLeft='calc(var(--sp-md) + '+depth+' * 20px)';row.appendChild(cell);});while(row.cells.length<11)row.appendChild(element('td',''));body.appendChild(row);row.dataset.key=key;row.classList.toggle('is-selected',key===workflow.focus);row.tabIndex=0;if(report){row.addEventListener('dblclick',report);row.addEventListener('keydown',function(event){if(event.key==='Enter'){event.preventDefault();report();}});var open=button(row.cells[0],'Open',report);open.className='act-btn loop-open';}return row;}
    sortedDisplay(visible,sort,function(run){return runSortValue(run,cycleRows(run),null,null,run.name||run.settings.config_name,sort.key,now);}).forEach(function(run){
      var cycles=cycleRows(run), latest=cycles.filter(function(cycle){return cycle.ai_evaluated||cycle.score!=null;}).pop(),checks=run.jobs.filter(function(job){return job.kind!=='optimizer';});
      var parent=line([(run.name||run.settings.config_name)+' · '+run.id.slice(0,8),run.status,{cpu:'Local CPU',gpu:'Local GPU',vast:'Vast.ai'}[run.settings.execution],run.summary_only?'—':duration(runDuration(run,now)),run.summary_only?'Loading…':checks.filter(function(job){return ['completed','complete'].includes(job.status);}).length+' / '+checks.length,run.summary_only?'Loading…':run.best?(run.best.candidate_id||'Selected'):'—','—',dateText(run.created_at)],0,run.id,function(){select(run.id);openReport('run',0,'overview');});
      overviewActivity(parent.cells[1],run);
      var bestCycle=cycles.find(function(cycle){return run.best&&cycle.round===run.best.round;})||latest;
      if(run.summary_only){parent.cells[9].textContent=parent.cells[10].textContent=run._detail_error?'Details unavailable':'Loading…';}
      else{overviewObserver(parent.cells[9],run,latest?latest.round:-1,'observer_holdout');overviewObserver(parent.cells[10],run,latest?latest.round:-1,'observer_full_range');}
      if(bestCycle){parent.cells[5].title='Best comparison · Loop '+(bestCycle.round+1);overviewGoals(parent.cells[5],bestCycle.goals||[],comparisonReference(run,cycles,bestCycle),completeComparison(bestCycle));}
      tableSelection(parent,run.id,function(){return selectedRuns;},function(){selected=run.id;workflow.focus=run.id;persistWorkflow();var url=new URL(location.href);url.searchParams.set('loop_id',selected);history.replaceState(null,'',url);renderWorkflow();});disclosure(parent.cells[0],run.id,renderWorkflow);
      if(run.summary_only){if(expanded.has(run.id))line([run._detail_error||'Loading Loop details…','','','','','','',''],1,run.id+':loading',function(){select(run.id);openReport('run',0,'overview');});return;}
      if(run.ended&&run.best)continueButton(parent.cells[0],run,null);
      var latestRound=Math.max.apply(null,run.jobs.filter(function(job){return job.kind==='optimizer';}).map(function(job){return job.round;}));overviewProxy(parent.cells[1],run.jobs.filter(function(job){return job.kind==='optimizer'&&job.round===latestRound;}));nativeLogButton(parent.cells[0],run,run.jobs.filter(function(job){return job.kind==='optimizer'&&job.round===latestRound;}));
      function observerLines(number,depth,jobLines){(run.observer_jobs||[]).filter(function(job){return job.round===number;}).forEach(function(job){var native=line([(number<0?'Start · ':'')+observerName(job)+' · user evaluation',job.display_status||job.status,'Local CPU',duration(job.ended_at&&job.run_started_at?job.ended_at-job.run_started_at:null),'','','',dateText(job.created_at)],depth,run.id+':observer:'+job.operation+(job.source_round==null?'':':'+number),function(){select(run.id);openReport(number<0?'initial':'cycle',Math.max(0,number),'performance');});overviewObserver(native.cells[job.kind==='observer_holdout'?9:10],run,number,job.kind,job);nativeLogButton(native.cells[0],run,[job]);backtestButton(native.cells[0],run,job);if(jobLines)jobLines.push({node:native,job:job,name:(number<0?'Start · ':'')+observerName(job)+' · user evaluation'});});}
      if(!expanded.has(run.id))return;
      line(['Initial evaluation',run.bootstrap?run.bootstrap.status:'Not recorded','','','','','',''],1,run.id+':initial',function(){select(run.id);openReport('initial',0,'overview');});
      var initialJobs=[];observerLines(-1,1,initialJobs);sortedDisplay(initialJobs,sort,function(entry){return runSortValue(run,cycles,null,entry.job,entry.name,sort.key,now);}).forEach(function(entry){body.appendChild(entry.node);});
      run.jobs.filter(function(job){return job.kind==='baseline';}).forEach(function(job){var baseline=line(['Start comparison',job.display_status||job.status,'Local CPU',duration(job.ended_at&&job.created_at?job.ended_at-job.created_at:null),'','','',''],1,run.id+':baseline',function(){select(run.id);openReport('initial',0,'backtests');});backtestTimes(baseline.cells[3],job,now);if(run.baseline&&run.baseline.assessment)overviewGoals(baseline.cells[5],run.baseline.assessment.goals||[],{goals:[],label:'Unchanged start'},false);nativeLogButton(baseline.cells[0],run,[job]);backtestButton(baseline.cells[0],run,job);});
      sortedDisplay(cycles,sort,function(cycle){return runSortValue(run,cycles,cycle,null,'Loop '+(cycle.round+1),sort.key,now);}).forEach(function(cycle){var jobLines=[],jobs=run.jobs.filter(function(job){return job.round===cycle.round;}),optimizers=jobs.filter(function(job){return job.kind==='optimizer';}),validations=jobs.filter(function(job){return job.kind!=='optimizer';}),key=run.id+':'+cycle.round;
        var round=line(['Loop '+(cycle.round+1),cycle.status,'',duration(cycle.duration_seconds),cycle.completed_backtests+' / '+cycle.backtests,cycle.ai_evaluated?(cycle.winner_candidate_id||'No qualified winner'):numeric(cycle.score),cycle.ai_evaluated?'View analysis':numeric(cycle.score_delta),''],1,key,function(){select(run.id);openReport('cycle',cycle.round,'overview');});overviewObserver(round.cells[9],run,cycle.round,'observer_holdout');overviewObserver(round.cells[10],run,cycle.round,'observer_full_range');var reference=comparisonReference(run,cycles,cycle);overviewGoals(round.cells[5],cycle.goals||[],reference,completeComparison(cycle));if(cycle.ai_evaluated){round.cells[7].title=cycle.reason||'';}else{round.cells[7].replaceChildren();overviewChange(round.cells[7],completeComparison(cycle)?cycle.score_delta:null,'max','score',reference.label);}round.cells[3].dataset.clock=key;disclosure(round.cells[0],key,renderWorkflow);
        if(cycle.round===run.round)overviewActivity(round.cells[1],run);
        overviewProxy(round.cells[1],optimizers);
        nativeLogButton(round.cells[0],run,optimizers);
        if(run.ended&&canContinueRound(cycle))continueButton(round.cells[0],run,cycle.round);
        if(!expanded.has(key))return;
        optimizers.forEach(function(job,index){var native=line([optimizers.length>1?'Optimizer Variant '+(index+1):'Optimizer',job.display_status||job.status,executionName(job.execution||run.settings.execution),duration(job.ended_at&&job.created_at?job.ended_at-job.created_at:null),'', '', '',dateText(job.created_at)],2,key+':'+job.operation,function(){select(run.id);openReport('cycle',cycle.round,'changes',job.operation);});overviewProxy(native.cells[1],[job]);nativeLogButton(native.cells[0],run,[job]);jobLines.push({node:native,job:job,name:optimizers.length>1?'Optimizer Variant '+(index+1):'Optimizer'});});
        observerLines(cycle.round,2,jobLines);
        validations.forEach(function(job,index){var native=line([(job.kind==='holdout'?'Final holdout':'Comparison backtest')+' '+(index+1),job.display_status||job.status,executionName(job.execution||'cpu'),duration(job.ended_at&&job.created_at?job.ended_at-job.created_at:null),'','','',dateText(job.created_at)],2,key+':'+job.operation,function(){select(run.id);openReport('cycle',cycle.round,'backtests');});backtestTimes(native.cells[3],job,now);var observation=(cycle.observations||[]).find(function(item){return item.operation===job.operation;});if(observation&&observation.assessment)overviewGoals(native.cells[5],observation.assessment.goals||[],reference,observation.assessment.comparable!==false&&observation.assessment.simulation_complete!==false);nativeLogButton(native.cells[0],run,[job]);backtestButton(native.cells[0],run,job);jobLines.push({node:native,job:job,name:(job.kind==='holdout'?'Final holdout':'Comparison backtest')+' '+(index+1)});});
        sortedDisplay(jobLines,sort,function(entry){return runSortValue(run,cycles,cycle,entry.job,entry.name,sort.key,now);}).forEach(function(entry){body.appendChild(entry.node);});
      });
    });
    Array.from(body.rows).forEach(function(row){
      var cell=row.cells[0],controls=Array.from(cell.children).filter(function(node){return node.tagName==='BUTTON';});
      if(!controls.length)return;
      var actions=element('div',undefined,'loop-row-actions');
      controls.forEach(function(control){
        if(control.classList.contains('loop-disclosure'))actions.prepend(control);
        else actions.appendChild(control);
      });
      controls.filter(function(control){return control.textContent==='Continue';}).forEach(function(control){actions.appendChild(control);});
      cell.appendChild(actions);
    });
    restoreTableState(host,saved);
    if(!body.children.length){var empty=element('tr'),cell=element('td',ended?'No finished loops.':'No queued or active loops.');cell.colSpan=11;empty.appendChild(cell);body.appendChild(empty);}
  }
  function syncContext() {
    ['loops-config','loops-queue','loops-results','loops-knowledge'].forEach(function(panel){var context=document.getElementById('ctx-'+panel);if(context){context.hidden=state.panel!==panel;context.style.display=context.hidden?'none':'';}});
    byId('nav-count-knowledge').hidden=state.panel!=='loops-knowledge';
    if(definitionsLoaded)selectedDefinitions.forEach(function(name){if(!definitions.some(function(row){return row.name===name;}))selectedDefinitions.delete(name);});
    var count=definitionsLoaded?definitions.filter(function(row){return selectedDefinitions.has(row.name);}).length:0;
    byId('edit-config').disabled=editorVisible||count!==1;byId('duplicate-config').disabled=editorVisible||count!==1;byId('queue-config').disabled=editorVisible||queueing||!count;byId('delete-config').disabled=editorVisible||!count;
    var currentRuns=rows.filter(function(row){return selectedRuns.has(row.id) && (state.panel==='loops-results'?row.ended:!row.ended);});var run=currentRuns[0];['queue','results'].forEach(function(panel){byId(panel+'-edit').disabled=currentRuns.length!==1||!run||run.summary_only;});
    ['queue','results'].forEach(function(panel){['observer_holdout','observer_full_range'].forEach(function(kind){byId(panel+'-compare-'+kind).disabled=currentRuns.length!==1||!hasEvaluationResults(run,kind);});});
    ['queue','results'].forEach(function(panel){var targets=rows.filter(function(row){return selectedRuns.has(row.id) && (panel==='results'?row.ended:!row.ended);});var node=byId(panel+'-delete');node.disabled=!targets.length||targets.some(function(row){return !row.deletable;});node.title=targets.some(function(row){return !row.deletable;})?'Stop the loop and wait for collection to finish before deleting it.':'';});
    ['start','pause','resume','stop'].forEach(function(action){var eligible=rows.filter(function(row){return selectedRuns.has(row.id) && (!['start','resume'].includes(action)||!row.summary_only) && (action==='start'?row.status==='queued':action==='pause'?['running','finishing','replacing_gpu'].includes(row.status):action==='resume'?row.status==='paused':!row.ended && row.status!=='stopping');});byId('queue-'+action).disabled=!eligible.length;});
    document.querySelectorAll('[data-create-ai-loop]').forEach(function(button){button.disabled=editorLoading||!nativeSource(button.dataset.createAiLoop);
      button.textContent=editorLoading?'Opening AI Loop…':'Create AI Loop';
      button.setAttribute('aria-busy',String(editorLoading));});
    document.querySelectorAll('.ctx-actions [data-busy]').forEach(function(button){button.disabled=true;});byId('form').hidden=!editorVisible;byId('config-list').hidden=editorVisible;root.querySelector('.panel-toolbar').hidden=editorVisible;
  }
  function nativeSource(panel) {
    var selected=panel==='configs'?Array.from(state.selectedConfigs):panel==='queue'?Array.from(state.selectedQueue):Array.from(state.selectedResults);
    if(selected.length!==1)return null;var id=selected[0];return panel==='queue' && id.startsWith('vast:')?{kind:'cloud',id:id.slice(5)}:{kind:{configs:'config',queue:'queue',results:'result'}[panel],id:id};
  }
  function onPanel() { if(!root)return;generation++;pollBlocked='';cancelLoopReads(true);if(pollFlight)pollAgain=true;syncContext();if(isLoopPanel())watch();else settleInitialView(true); }
  function renderRecoveryPreview(parent,preview) {
    if(!preview)return;
    reportTable(parent,['AI preview'+(preview.provisional?' (provisional)':''),'Value'],[['Context',preview.context],['Context source',preview.context_pending?'Reported by normal response':preview.context_source||'Provider'],['Effective archive limit',preview.native_archive.effective],['Streaming',preview.streaming?'Yes':'No'],['Per-call timeout (s)',preview.streaming?'Progress watchdog':preview.call_timeout_seconds||'Progress watchdog']]);
    if(preview.historical_sources)reportTable(parent,['Historical preview','Value'],preview.historical_sources.mode==='not_applicable'?[['Source selection','Not needed after initial planning']]:[['Sources',preview.historical_sources.sources.length],['In request',preview.historical_sources.in_a],['Available on demand',preview.historical_sources.in_b]]);
  }
  function updateRecoveryFeedback(id,override) {
    document.querySelectorAll('[data-loop-recovery]').forEach(function(sectionNode){
      if(id&&sectionNode.dataset.loopRecovery!==id)return;
      var work=override||recoveryActions.get(sectionNode.dataset.loopRecovery)||{};
      var status=sectionNode.querySelector('[data-recovery-status]');
      status.textContent=work.message||'';status.hidden=!work.message;
      status.className=work.error?'loop-error':'muted-line';status.setAttribute('role',work.error?'alert':'status');
      sectionNode.querySelectorAll('[data-recovery-action]').forEach(function(control){
        control.disabled=!!work.pending;
        control.textContent=work.pending&&control.dataset.recoveryAction===work.action?(work.action==='preview'?'Preparing…':'Applying…'):control.dataset.recoveryLabel;
        if(work.pending)control.setAttribute('aria-busy','true');else control.removeAttribute('aria-busy');
      });
      sectionNode.querySelectorAll('input').forEach(function(input){input.disabled=!!work.pending;});
      var preview=sectionNode.querySelector('[data-recovery-preview]'),signature=JSON.stringify(work.preview||null);
      if(preview.dataset.signature!==signature){preview.dataset.signature=signature;preview.replaceChildren();renderRecoveryPreview(preview,work.preview);}
    });
  }
  function renderAIRecovery(parent,row) {
    if(row.ai_pause){parent.appendChild(element('h4','AI paused · '+row.ai_pause.reason));parent.appendChild(element('p',row.ai_pause.message,'loop-analysis'));}
    if(row.ai_evidence_status)reportTable(parent,['AI evidence','Value'],[['Mandatory pages',row.ai_evidence_status.required_pages],['Tool calls',row.ai_evidence_status.tool_calls],['Dialogs',row.ai_evidence_status.dialogs]]);
    if(row.knowledge_summary)reportTable(parent,['Findings','Value'],[['Included',row.knowledge_summary.included],['Available',row.knowledge_summary.eligible],['Deferred',row.knowledge_summary.omitted]]);
    (row.jobs||[]).filter(function(job){return job.optimizer_archive;}).slice(-1).forEach(function(job){reportTable(parent,['Native archive','Value'],[['Effective Pareto limit',job.optimizer_archive.effective],['Requested',job.optimizer_archive.requested],['Context',job.optimizer_archive.context]]);});
    if(row.bootstrap_evidence_preview)reportTable(parent,['Historical advice','Value'],[['In request',row.bootstrap_evidence_preview.in_a],['Available on demand',row.bootstrap_evidence_preview.in_b]]);
    renderRecoveryPreview(parent,row.ai_preview);
    if(!['queued','paused'].includes(row.status))return;
    var values=recoveryDrafts.get(row.id)||{},saved=row.settings,sectionNode=section(parent,'AI recovery limits'),form=grid(sectionNode);
    sectionNode.dataset.loopRecovery=row.id;
    var fields=[['tokens','ai_decision_token_limit','Tokens per decision'],['usd','ai_decision_usd_limit','USD per decision'],['decision','decision_timeout_seconds','Optional decision timeout (s)'],['call','model_call_timeout_seconds','Optional HTTP call timeout (s)']];
    fields.forEach(function(spec){var key=spec[1],value=Object.prototype.hasOwnProperty.call(values,key)?values[key]:saved[key],input=field(form,'recover-'+spec[0],spec[2],'number',value==null?'':value,{min:.000001,step:spec[0]==='usd'?'any':'1'},4);input.addEventListener('input',function(){values[key]=input.value;saveRecoveryDraft(row.id,values);});});
    var advice=field(form,'recover-advice','Use historical advice','checkbox',undefined,undefined,4);advice.checked=Object.prototype.hasOwnProperty.call(values,'historical_advice')?values.historical_advice:saved.historical_advice!==false;advice.addEventListener('change',function(){values.historical_advice=advice.checked;saveRecoveryDraft(row.id,values);});
    [['preview','Preview AI limits'],[row.status==='paused'?'resume':'start',row.status==='paused'?'Resume with current AI selection':'Review and start']].forEach(function(spec){
      var control=button(sectionNode,spec[1],function(){action(row.id,spec[0]);});control.dataset.recoveryAction=spec[0];control.dataset.recoveryLabel=spec[1];
    });
    var status=element('p',undefined,'muted-line');status.dataset.recoveryStatus='';status.hidden=true;status.setAttribute('aria-live','polite');sectionNode.appendChild(status);
    var preview=element('div');preview.dataset.recoveryPreview='';sectionNode.appendChild(preview);
    updateRecoveryFeedback(row.id);
  }
  async function action(id, name) {
    var work;
    function current(){return !stopped&&(!work||recoveryActions.get(id)===work);}
    try {
      var body={action:name},row=rows.find(function(item){return item.id===id;});
      if(!row)throw new Error('The selected Loop is no longer available.');
      if(['preview','resume','start'].includes(name)){
        var previous=recoveryActions.get(id);if(previous&&previous.pending)return;
        work={pending:true,action:name,message:'Checking the selected AI model…',preview:previous&&previous.preview};
        if(!previous&&recoveryActions.size>=128){
          var discard=Array.from(recoveryActions).find(function(entry){return !entry[1].pending;});
          if(discard)recoveryActions.delete(discard[0]);
          else{work.pending=false;work.error=true;work.message='Wait for the other Loop actions to finish.';updateRecoveryFeedback(id,work);return;}
        }
        recoveryActions.set(id,work);updateRecoveryFeedback(id);
      }
      if((name==='start'||name==='resume'||name==='preview')&&!(name==='resume'&&row.gpu_replacement)){
        if(name==='preview')body.action=row.status==='paused'?'resume':'start';
        body.selection=await PBGuiAI.ensureSelection();
        if(!current())return;
        body.ai_settings=Object.assign({},recoveryDrafts.get(id)||{});
        Object.keys(body.ai_settings).forEach(function(key){if(key==='historical_advice')return;var value=body.ai_settings[key];body.ai_settings[key]=value===''?null:Number(value);if(value!==''&&!(body.ai_settings[key]>0))throw new Error('AI limits must be positive numbers.');});
        work.message='Preparing AI preview…';updateRecoveryFeedback(id);
        var preview=await request('/'+id+'/ai-preview',body,null,{readOnly:true,timeout:30000});
        if(!current())return;
        work.preview=preview;
        if(name==='preview'){work.message='AI preview ready.';updateRecoveryFeedback(id);return;}
        if(preview.paid){
          var tokenLimit=body.ai_settings.ai_decision_token_limit||row.settings.ai_decision_token_limit,usdLimit=body.ai_settings.ai_decision_usd_limit||row.settings.ai_decision_usd_limit;
          if(!(tokenLimit>0&&usdLimit>0)){select(id);openReport('run',0,'overview');throw new Error('Set positive token and USD limits in AI recovery limits before starting a paid AI model.');}
          var accepted=await PBGuiDialogs.confirm({title:'AI spending limits',message:'Authorize up to '+tokenLimit+' tokens and $'+usdLimit+' per AI decision. Each tool follow-up re-sends its input; cache discounts are not assumed. Uncached single-call upper estimate: $'+Number(preview.uncached_call_upper_estimate_usd||0).toFixed(4)+'. Up to '+preview.maximum_decisions+' AI decisions across '+preview.maximum_attempts+' optimizer attempts (AI spending ceiling $'+Number(usdLimit*preview.maximum_decisions).toFixed(2)+'); rental charges are separate.',confirmText:'Authorize and '+name});if(!current())return;if(!accepted){work.message='Action cancelled.';return;}
          body.ai_settings.ai_decision_token_limit=tokenLimit;body.ai_settings.ai_decision_usd_limit=usdLimit;body.ai_settings.ai_budget_confirmed=true;
        }
        if(row.has_interrupted_ai){
          body.acknowledge_interrupted=await PBGuiDialogs.confirm({title:'Retry AI evidence',message:'Resume this evidence decision? Any uncertain earlier model usage remains reserved; required archives must still match their original checksums.',confirmText:'Resume'});if(!current())return;if(!body.acknowledge_interrupted){work.message='Action cancelled.';return;}
        }
      }
      if(!current())return;
      if(work){work.message=name==='resume'?'Resuming Loop…':'Starting Loop…';updateRecoveryFeedback(id);}
      await request('/'+id+'/action',body);
      if(!current())return;
      if(work){work.message='Action accepted. Updating Loop status…';updateRecoveryFeedback(id);}
      recoveryDrafts.delete(id);workflow.recovery_drafts=Object.fromEntries(recoveryDrafts);persistWorkflow();uiError='';await poll();
    }catch(exc){if(current()){if(work){work.error=true;work.message=exc.message||String(exc);}error(exc);}}
    finally{if(work&&recoveryActions.get(id)===work){work.pending=false;updateRecoveryFeedback(id);}}
  }
  function cancelRentalRead() {
    rentalGeneration++;
    if(rentalFlight)rentalFlight.controller.abort();
    rentalFlight=null;
  }
  async function loadRental(run, panel, selection) {
    var key=[run.id,panel,selection,state.navigationSeq].join(':');
    if(rentalFlight&&rentalFlight.key===key)return rentalFlight.promise;
    cancelRentalRead();
    var token=rentalGeneration,flight={key:key,controller:new AbortController()};
    rentalFlight=flight;
    flight.promise=(async function(){
      try {
        var rentalData=await request('/'+run.id+'/rental',null,null,{signal:flight.controller.signal}).catch(function(exc){return {error:exc.message};});
        var currentRun=rentalRun();
        if(stopped||token!==rentalGeneration||key!==[run.id,state.panel,selected,state.navigationSeq].join(':')||!currentRun||currentRun.id!==run.id)return;
        var previousRental=(rentalSnapshots.get(run.id)||{}).rental;
        if(previousRental&&rentalData.rental&&previousRental.worker_id===rentalData.rental.worker_id&&
          Number((previousRental.billing||{}).reported_at||0)>Number((rentalData.rental.billing||{}).reported_at||0))rentalData.rental.billing=previousRental.billing;
        rentalSnapshots.clear();rentalSnapshots.set(run.id,rentalData);renderRental();refreshRentalBilling(currentRun,rentalData.rental);
      } finally {if(rentalFlight===flight)rentalFlight=null;}
    })();
    return flight.promise;
  }
  function showLoopLoading(panel) {
    if(rows.length)return;
    var host=document.getElementById(panel+'-table');
    if(host&&!host.firstElementChild){var status=element('p','Loading AI Loops…','muted-line');status.dataset.loopLoading='';status.setAttribute('role','status');host.appendChild(status);}
    if(reportView&&reportOverlay&&!reportOverlay.classList.contains('is-open')){
      reportTitle.textContent=reportView==='cycle'?'Round '+(reportRound+1)+' · Loading…':'Loading Loop report…';
      reportBody.textContent='Loading Loop report…';reportOverlay.classList.add('is-open');reportOverlay.setAttribute('aria-hidden','false');reportWindow.fit();
      reportTabs.querySelectorAll('button').forEach(function(item){item.classList.toggle('selected',item.dataset.tab===reportTab);item.setAttribute('aria-selected',String(item.dataset.tab===reportTab));});
      document.getElementById('loop-report-close').focus({preventScroll:true});
    }
  }
  function loadAuxiliary(path,panel,navigation,apply){
    var blocked=auxiliaryBlocked.get(path);if(blocked&&blocked.panel===panel&&blocked.navigation===navigation)return;
    var previous=auxiliaryFlights.get(path);
    if(previous&&previous.panel===panel&&previous.navigation===navigation)return;
    if(previous)previous.controller.abort();
    var flight={panel:panel,navigation:navigation,controller:new AbortController()};auxiliaryFlights.set(path,flight);
    request(path,null,null,{signal:flight.controller.signal,timeout:path==='/configs'?60000:15000}).then(function(value){
      if(stopped||panel!==state.panel||navigation!==state.navigationSeq)return;
      apply(value);renderWorkflow();
    }).catch(function(exc){
      if(!stopped&&panel===state.panel&&navigation===state.navigationSeq&&exc.name!=='AbortError'){
        if(!exc.transient)auxiliaryBlocked.set(path,{panel:panel,navigation:navigation});
        if(path.startsWith('/knowledge')){knowledgeError=exc.message;renderKnowledge();}
        else{uiErrorPanel=panel;uiError=exc instanceof TypeError&&/Failed to fetch|NetworkError|Load failed/i.test(exc.message)?'Connection interrupted. Retrying automatically…':'Could not load Loop configurations: '+exc.message;showMessages();}
      }
    }).finally(function(){if(auxiliaryFlights.get(path)===flight)auxiliaryFlights.delete(path);});
  }
  function scheduleDetails(){
    var requestedLog=new URL(location.href).searchParams.get('loop_log_run');
    detailQueue=rows.filter(function(row){return row._detail_revision!==row.view_revision&&row.view_revision&&
      row._detail_blocked_revision!==row.view_revision&&
      (row.id===selected&&reportView||row.id===logRun||row.id===requestedLog||state.panel==='loops-queue'&&!row.ended||state.panel==='loops-results'&&row.ended);
    }).sort(function(a,b){return Number(b.id===selected)-Number(a.id===selected)||Number(expanded.has(b.id))-Number(expanded.has(a.id));}).map(function(row){return {id:row.id,revision:row.view_revision,panel:state.panel,navigation:state.navigationSeq};});
    pumpDetails();
  }
  function pumpDetails(){
    while(!stopped&&detailActive<2&&detailQueue.length){
      var task=detailQueue.shift(),row=rows.find(function(item){return item.id===task.id;});
      if(!row||task.panel!==state.panel||task.navigation!==state.navigationSeq||row.view_revision!==task.revision||row._detail_revision===task.revision)continue;
      var previous=detailFlights.get(task.id);
      if(previous)continue;
      startDetail(task);
    }
  }
  function startDetail(task){
    var started=performance.now();
    var flight={revision:task.revision,controller:new AbortController()};detailFlights.set(task.id,flight);detailActive++;
    request('/'+task.id,null,null,{signal:flight.controller.signal}).then(function(value){
      var index=rows.findIndex(function(item){return item.id===task.id;});
      if(stopped||task.panel!==state.panel||task.navigation!==state.navigationSeq||index<0)return;
      var current=rows[index];
      if(current._detail_updated_at>value.updated_at)return;
      value._detail_revision=value.view_revision||task.revision;value.summary_only=false;
      value._detail_updated_at=value.updated_at;
      // A progress poll can advance while a valid snapshot is loading. Keep
      // newer overview metadata and accept the detailed snapshot underneath it.
      // Its own revision remains pending, so the next poll catches up normally.
      if(current.updated_at>value.updated_at){
        var metadata=Object.assign({},current);
        ['jobs','observer_jobs','history','cycles','best','optimizer_assessment','validation_recovery','decision_repair','_detail_error','_detail_blocked_revision',
          '_detail_revision','_detail_updated_at','summary_only'].forEach(function(key){delete metadata[key];});
        metadata.settings=Object.assign({},value.settings,metadata.settings);
        value=Object.assign({},value,metadata);
      }
      rows[index]=value;render();restoreLoopScroll();restoreNativeLog();settleInitialView(false);
      if(task.id===selected){navigationTiming('detail',started);if(!document.documentElement.hasAttribute('data-pbgui-loop-first-detail-ms'))navigationTiming('first-detail',0);}
    }).catch(function(exc){
      var row=rows.find(function(item){return item.id===task.id;});
      if(!stopped&&task.panel===state.panel&&task.navigation===state.navigationSeq&&row&&row.view_revision===task.revision&&exc.name!=='AbortError'){
        row._detail_error='Could not load Loop details: '+exc.message;
        if(task.id===selected)settleInitialView(true);
        if(!exc.transient)row._detail_blocked_revision=task.revision;
        render();
      }
    }).finally(function(){if(detailFlights.get(task.id)===flight)detailFlights.delete(task.id);detailActive--;pumpDetails();});
  }
  function mergeOverview(incoming){
    return incoming.map(function(row){
      if(!row.summary_only)return row;
      var old=rows.find(function(item){return item.id===row.id;});
      if(!old)return row;
      if(old.updated_at>row.updated_at)return old;
      if(old.summary_only){if(old.view_revision===row.view_revision){row._detail_error=old._detail_error;row._detail_blocked_revision=old._detail_blocked_revision;}return row;}
      var metadata=Object.assign({},row);['jobs','observer_jobs','history','cycles','best','optimizer_assessment','validation_recovery','decision_repair'].forEach(function(key){delete metadata[key];});
      metadata.settings=Object.assign({},old.settings,metadata.settings);
      var merged=Object.assign({},old,metadata,{summary_only:false});
      if(old._detail_revision===row.view_revision)merged.deletable=old.deletable;
      return merged;
    });
  }
  async function pollCycle() {
    var token=++generation,panel=state.panel,navigation=state.navigationSeq;
    if(panel==='loops-instructions'){await PBGuiLoopInstructions.refresh();return;}
    showLoopLoading(panel);
    loadAuxiliary('/configs',panel,navigation,function(value){definitions=value.configs;definitionsLoaded=true;if(uiError.startsWith('Could not load Loop configurations: ')||uiError==='Connection interrupted. Retrying automatically…')uiError='';});
    if(panel==='loops-knowledge')loadAuxiliary('/knowledge?limit=200',panel,navigation,function(value){knowledgeEntries=value.entries||[];knowledgeLoaded=true;knowledgeError='';});
    try {
      var value=await request('?summary=true');
      if(stopped||token!==generation||panel!==state.panel||navigation!==state.navigationSeq)return;
      rows=mergeOverview(value.loops);overviewLoaded=true;pollError='';pollBlocked='';
      if(selected&&!rows.some(function(row){return row.id===selected;})){forgetRun(selected);uiErrorPanel=panel;uiError='The selected loop is no longer available.';}
      selectedRuns.forEach(function(id){if(!rows.some(function(row){return row.id===id;}))forgetRun(id);});
      render();restoreLoopScroll();if(loopRenderStarted!==null){navigationTiming('return-report',loopRenderStarted);loopRenderStarted=null;}
      scheduleDetails();
      settleInitialView(false);
      var rentalTarget=panel==='loops-queue'&&rentalRun();
      if(rentalTarget)loadRental(rentalTarget,panel,selected);else cancelRentalRead();
      var requestedLog=new URL(location.href).searchParams.get('loop_log_run');
      if(!rows.some(function(row){return row.id===requestedLog&&row.summary_only;}))await restoreNativeLog();
    } catch(exc){if(!stopped&& token ===generation&&panel===state.panel&&navigation===state.navigationSeq&&exc.name!=='AbortError'){settleInitialView(true);document.querySelectorAll('[data-loop-loading]').forEach(function(node){node.textContent='Could not load AI Loops.';});if(!rows.length&&reportView&&reportBody)reportBody.textContent='Could not load Loop report: '+exc.message;if(!exc.transient)pollBlocked=panel;pollErrorPanel=panel;pollError=exc instanceof TypeError&&/Failed to fetch|NetworkError|Load failed/i.test(exc.message)?'Connection interrupted. Retrying automatically…':exc.message||String(exc);showMessages();}}
  }
  async function poll(force) {
    if(stopped||force===false&&pollBlocked===state.panel)return;
    pollBlocked='';
    if(force!==false)cancelRentalRead();
    if(pollFlight){if(force!==false)pollAgain=true;return pollFlight;}
    pollAgain=false;
    pollFlight=(async function(){do{pollAgain=false;await pollCycle();}while(pollAgain&&!stopped);})().finally(function(){pollFlight=null;});
    return pollFlight;
  }
  async function watch() {
    clearTimeout(timer);
    var token = ++watchGeneration;
    if (stopped) return;
    if (!document.hidden && window.state && isLoopPanel()) await poll(false);
    if (!stopped && token === watchGeneration) timer = setTimeout(watch, 3000);
  }
  function mount() {
    if (!window.optimizeEditorAdapter || !optimizeEditorAdapter.isV8 || root) return;
    runColumns.forEach(function(column){if(column[0]==='holdout')column[1]=optimizeEditorAdapter.isV9?'Holdout CAGR / DD':'Holdout gain / DD';if(column[0]==='full_range')column[1]=optimizeEditorAdapter.isV9?'Full range CAGR / DD':'Full range gain / DD';});
    base = String(API_BASE).replace(/\/$/, '') + '/loops';
    PBGuiLoopInstructions.mount(base);
    var template = element('button', 'AI Loop Template', 'sb-btn accent'); template.id = 'btn-ai-loop-template'; template.type = 'button';
    template.addEventListener('click', function () { window.PBGuiAILoopTemplates.open(template); });
    document.getElementById('sidebar-inner').insertBefore(template, document.getElementById('ctx-configs'));
    try { if (sessionStorage.getItem(optimizeEditorAdapter.isV9 ? 'pbgui.ai.v9.loop-template.open' : 'pbgui.ai.loop-template.open') === '1') window.PBGuiAILoopTemplates.open(template); } catch (_) {}
    ['config','queue','results'].forEach(function(kind){var panel='loops-'+kind;PANEL_META[panel]={title:'AI Loops '+({config:'Config',queue:'Queue',results:'Results'}[kind]),subtitle:''};var view=element('div',undefined,'view-panel loop-panel');view.id='panel-'+panel;document.getElementById('panel-configs').parentNode.appendChild(view);if(kind==='config')root=view;
      var nav=element('button','AI Loops '+({config:'Config',queue:'Queue',results:'Results'}[kind]),'sb-section');nav.dataset.panel=panel;nav.addEventListener('click',function(){selectPanel(panel);watch();});var count=element('span','0','sb-count');count.id='loop-nav-count-'+kind;count.style.marginLeft='auto';nav.appendChild(count);document.getElementById('sidebar-inner').insertBefore(nav,document.querySelector('#sidebar-inner .sb-sep'));
      var context=element('div',undefined,'ctx-actions');context.id='ctx-'+panel;context.hidden=true;document.getElementById('sidebar-inner').appendChild(context);
      var toolbar=element('div',undefined,'panel-toolbar');view.appendChild(toolbar);var filter=element('input',undefined,'panel-input');filter.type='text';filter.style.maxWidth='260px';filter.placeholder='Search loop name...';filter.setAttribute('aria-label','Search AI Loops '+kind);filter.value=workflow[kind==='config'?'config_filter':panel+'_filter']||'';toolbar.appendChild(filter);filter.addEventListener('input',function(){workflow[kind==='config'?'config_filter':panel+'_filter']=filter.value;persistWorkflow();renderWorkflow();});
      if(kind!=='config'){var status=element('select',undefined,'panel-input');status.style.width='auto';choices(status,[{id:'',label:'All statuses'}].concat((kind==='queue'?['queued','running','paused','finishing','replacing_gpu','stopping']:['completed','failed','unconfirmed','stopped']).map(function(value){return {id:value,label:value};})),workflow[panel+'_status']);status.setAttribute('aria-label','Status filter');toolbar.appendChild(status);status.addEventListener('change',function(){workflow[panel+'_status']=status.value;persistWorkflow();renderWorkflow();});var message=element('p','','loop-error');message.id=panel+'-message';view.appendChild(message);var table=element('div');table.id=panel+'-table';view.appendChild(table);}
    });
    var rentalPanel=element('div',undefined,'panel-toolbar');rentalPanel.id='loop-rental';rentalPanel.hidden=true;
    rentalPanel.setAttribute('role','region');rentalPanel.setAttribute('aria-label','Loop rental');
    rentalPanel.appendChild(element('strong','','muted-line')).id='loop-rental-summary';
    var rentalStatus=element('span','','muted-line');rentalStatus.id='loop-rental-status';rentalStatus.setAttribute('role','status');rentalStatus.style.flexBasis='100%';rentalPanel.appendChild(rentalStatus);
    var rentalCost=element('span','','muted-line');rentalCost.id='loop-rental-cost';rentalCost.setAttribute('role','status');rentalCost.style.flexBasis='100%';rentalPanel.appendChild(rentalCost);
    var startupStatus=element('span','','muted-line');startupStatus.id='loop-startup-status';startupStatus.setAttribute('role','status');startupStatus.style.flexBasis='100%';startupStatus.hidden=true;rentalPanel.appendChild(startupStatus);
    var budgetLabel=element('label','Budget $');budgetLabel.htmlFor='loop-rental-budget';rentalPanel.appendChild(budgetLabel);
    var rentalBudget=element('input',undefined,'panel-input');rentalBudget.id='loop-rental-budget';rentalBudget.type='number';rentalBudget.min='0.1';rentalBudget.max='100';rentalBudget.step='0.01';rentalBudget.style.width='90px';rentalPanel.appendChild(rentalBudget);
    var budgetSave=button(rentalPanel,'Save budget',saveRentalBudget);budgetSave.id='loop-rental-budget-save';budgetSave.title='Recalculate the rental end after worker confirmation. Loop time stays unchanged.';
    var rentalLabel=element('label','Extend by ');rentalLabel.htmlFor='loop-rental-minutes';rentalPanel.appendChild(rentalLabel);
    var rentalMinutes=element('input',undefined,'panel-input');rentalMinutes.id='loop-rental-minutes';rentalMinutes.type='number';rentalMinutes.min='1';rentalMinutes.max=String(168*60);rentalMinutes.step='1';rentalMinutes.value=String(workflow.rental_minutes||60);rentalMinutes.style.width='90px';rentalMinutes.addEventListener('input',function(){workflow.rental_minutes=rentalMinutes.value;persistWorkflow();renderRental();});rentalPanel.appendChild(rentalMinutes);
    rentalPanel.appendChild(element('span','minutes'));
    var rentalExtend=button(rentalPanel,'Extend rental & loop',extendRental);rentalExtend.id='loop-rental-extend';
    var rentalReplace=button(rentalPanel,'Replace GPU and continue loop',async function(){
      var run=rentalRun(),data=run&&rentalSnapshots.get(run.id),rental=data&&data.rental;
      if(!run||!rental||rentalBusy)return;
      rentalBusy=true;renderRental();
      try{await window.PBGuiLoopGPUReplacement.run({base:base,loop_id:run.id,worker_id:rental.worker_id,isCurrent:function(){var current=rentalRun();return !!root&&current&&current.id===run.id;}});await poll();}
      catch(exc){error(exc);}
      finally{rentalBusy=false;renderRental();}
    });rentalReplace.id='loop-rental-replace';
    rentalPanel.appendChild(element('span','Extending time uses the existing budget.','muted-line'));
    document.getElementById('panel-loops-queue').insertBefore(rentalPanel,document.getElementById('loops-queue-table'));
    PANEL_META['loops-knowledge']={title:'AI Loops Knowledge',subtitle:''};
    var knowledgeView=element('div',undefined,'view-panel loop-panel');knowledgeView.id='panel-loops-knowledge';root.parentNode.appendChild(knowledgeView);
    var knowledgeNav=element('button','AI Loops Knowledge','sb-section');knowledgeNav.dataset.panel='loops-knowledge';knowledgeNav.addEventListener('click',function(){selectPanel('loops-knowledge');watch();});
    var knowledgeCount=element('span','—','sb-count');knowledgeCount.id='loop-nav-count-knowledge';knowledgeCount.style.marginLeft='auto';knowledgeNav.appendChild(knowledgeCount);document.getElementById('sidebar-inner').insertBefore(knowledgeNav,document.querySelector('#sidebar-inner .sb-sep'));
    var knowledgeToolbar=element('div',undefined,'panel-toolbar'), knowledgeSearch=element('input',undefined,'panel-input');knowledgeSearch.type='search';knowledgeSearch.placeholder='Search findings...';knowledgeSearch.setAttribute('aria-label','Search learned findings');knowledgeSearch.style.maxWidth='360px';knowledgeSearch.value=workflow.knowledge_filter||'';knowledgeSearch.addEventListener('input',function(){workflow.knowledge_filter=knowledgeSearch.value;persistWorkflow();renderKnowledge();});knowledgeToolbar.appendChild(knowledgeSearch);knowledgeView.appendChild(knowledgeToolbar);
    knowledgeView.appendChild(element('p','Loading findings…','muted-line')).id='loop-knowledge-status';knowledgeView.appendChild(element('p','','loop-error')).id='loops-knowledge-message';knowledgeView.appendChild(element('div')).id='loop-knowledge-list';
    function side(kind,id,label,callback){var node=button(document.getElementById('ctx-loops-'+kind),label,function(){if(node.dataset.busy)return;node.dataset.busy='1';node.disabled=true;Promise.resolve().then(callback).catch(error).finally(function(){delete node.dataset.busy;syncContext();});});node.className='sb-btn';node.id='loop-'+id;return node;}
    side('config','new-config','New Config',newDefinition);
    side('config','edit-config','Edit Selected',function(){return openDefinition(definitions.find(function(row){return selectedDefinitions.has(row.name);}),false);});
    side('config','duplicate-config','Duplicate',function(){return openDefinition(definitions.find(function(row){return selectedDefinitions.has(row.name);}),true);});
    side('config','queue-config','Queue Selected',function(){return queueDefinitions(Array.from(selectedDefinitions));});
    side('config','delete-config','Delete Selected',deleteDefinitions).classList.add('danger');
    ['queue','results'].forEach(function(kind){side(kind,kind+'-edit','Edit Selected',function(){return editRun(rows.find(function(row){return selectedRuns.has(row.id) && (kind==='results'?row.ended:!row.ended);}));});side(kind,kind+'-delete','Delete Selected',function(){return deleteRuns(kind);}).classList.add('danger');});
    ['queue','results'].forEach(function(panel){['observer_holdout','observer_full_range'].forEach(function(kind){side(panel,panel+'-compare-'+kind,kind==='observer_holdout'?'Compare all Holdouts':'Compare all Full Time Ranges',function(){var run=rows.find(function(row){return selectedRuns.has(row.id)&&(panel==='results'?row.ended:!row.ended);});openEvaluationComparison(run,kind);});});});
    ['start','pause','resume','stop'].forEach(function(name){side('queue','queue-'+name,name[0].toUpperCase()+name.slice(1)+' Selected',async function(){for(var row of rows.filter(function(row){return selectedRuns.has(row.id);})) {if(name==='start'&&row.status!=='queued'||name==='pause'&&!['running','finishing','replacing_gpu'].includes(row.status)||name==='resume'&&row.status!=='paused'||name==='stop'&&(row.ended||row.status==='stopping'))continue;await action(row.id,name);}});});
    ['configs','queue','results'].forEach(function(panel){var node=button(document.getElementById('ctx-'+panel),'Create AI Loop',function(){var source=nativeSource(panel);if(source && !editorLoading)createFromSource(source).catch(function(exc){
      if(exc.name==='AbortError')return;
      var status=document.getElementById('loop-open-error-'+panel);
      status.textContent=exc.message;status.hidden=false;
    });});node.className='sb-btn info';node.dataset.createAiLoop=panel;node.disabled=true;
      var status=element('p','','loop-error');status.id='loop-open-error-'+panel;status.hidden=true;
      status.setAttribute('role','alert');node.after(status);node.addEventListener('click',function(){status.hidden=true;});});
    root.appendChild(element('div')).id='loop-config-list';
    var form = element('form', undefined, 'loop-form editor-shell'); root.appendChild(form);form.id='loop-form';form.hidden=true;
    var setup = section(form, 'Starting configuration');
    setup.appendChild(element('p', 'New loop setup', 'muted-line')).id = 'loop-setup-source';
    var row=grid(setup);field(row,'name','Name','text','',{required:'',maxlength:120},8);
    row = grid(setup);
    field(row, 'config', 'PB' + optimizeEditorAdapter.version.slice(1) + ' configuration', 'select', undefined, undefined, 4);
    field(row, 'execution', 'Execution', 'select', undefined, undefined, 4);
    setup.appendChild(element('p', '', 'muted-line loop-resources')).id = 'loop-resources';

    var trading = section(form, 'Coins and positions'); row = grid(trading);
    field(row, 'coins', 'Coins', 'text', '', {placeholder: 'Enter coins or leave blank to use config'}, 4);
    var direction = field(row, 'direction', 'Direction', 'select');
    choices(direction, [{id:'config', label:'Use config'}, {id:'both', label:'Long and short'}, {id:'long', label:'Long'}, {id:'short', label:'Short'}]);
    field(row, 'positions', 'Total position capacity', 'number', '', {min:1, max:1000, placeholder:'From config'});
    field(row, 'max-twe', 'Maximum TWE per active side', 'number', '', {min:.000001, max:1000, step:'any', placeholder:'Optional ceiling'});
    row = grid(trading);
    var hsl = field(row, 'hsl-mode', 'HSL', 'select', undefined, undefined, 4);
    choices(hsl, [{id:'off',label:'Off'}, {id:'on',label:'On'}, {id:'auto',label:'Auto · AI decides'}], 'auto');
    row = grid(trading);
    var split = element('div', undefined, 'loop-position-split span-4'); split.id = 'loop-position-split'; row.appendChild(split);
    field(split, 'long', 'Long capacity', 'number', '', {min:0, placeholder:'Optional'});
    field(split, 'short', 'Short capacity', 'number', '', {min:0, placeholder:'Optional'});
    field(row, 'scenario', 'Allow AI to change Scenario Editor', 'checkbox', undefined, undefined, 2).checked = false;
    field(row, 'strategy', 'Allow AI to change strategy (ema_anchor / trailing_martingale)', 'checkbox', undefined, undefined, 2).checked = false;

    var goals = section(form, 'Result goals');
    var goalGrid = element('div', undefined, 'loop-goal-grid'); goals.appendChild(goalGrid);
    ['gain','drawdown','uptrend','consistency','trades','robustness'].forEach(function (name) {
      var label = {gain:'Gain',drawdown:'Low drawdown',uptrend:'Stable uptrend',consistency:'Consistent time windows',trades:'Enough trades',robustness:'Robust across coins'}[name];
      var pair = element('div', undefined, 'loop-goal'); goalGrid.appendChild(pair);
      var input = field(pair, name, label, 'checkbox'); input.checked = ['gain','drawdown','uptrend'].includes(name);
      var target = field(pair, name + '-target', 'Target', 'number', '', {step:'any', placeholder:'Optional · metric units'});
      target.disabled = !input.checked;
      input.addEventListener('change', function () { target.disabled = !input.checked; });
    });
    row = grid(goals); field(row, 'goals', 'Additional goals and priorities', 'textarea', '', {maxlength:8000, placeholder:'Describe additional objectives or priorities…'}, 8);

    var limits = section(form, 'Run limits'); row = grid(limits);
    var researchMode=field(row,'research-mode','Research mode','select',undefined,undefined,4);
    choices(researchMode,[{id:'adaptive',label:'Adaptive search'},{id:'scoring_study',label:'Scoring comparison (PB9)'}]);
    researchMode.closest('.form-group').hidden=true;
    row=grid(limits);row.id='loop-study-controls';row.hidden=true;
    field(row,'study-combinations','Additional scoring combinations','number',3,{min:1,max:30,step:1});
    field(row,'study-finalists','Settings to confirm','number',2,{min:1,max:5,step:1});
    field(row,'study-repetitions','Total runs per finalist','number',3,{min:2,max:10,step:1});
    var studyPreview=element('div');studyPreview.id='loop-study-preview';studyPreview.hidden=true;limits.appendChild(studyPreview);
    researchMode.addEventListener('change',function(){if(researchMode.value==='scoring_study'){byId('scenario').checked=false;byId('strategy').checked=false;byId('parallel').value=1;}syncStudyControls();});
    row=grid(limits);
    var runMode = field(row, 'run-mode', 'Limit per optimizer run', 'select', undefined, undefined, 4);
    choices(runMode, [{id:'config', label:'Use config'}, {id:'iters', label:optimizeEditorAdapter.isV9 ? 'Native completed candidates (iters)' : 'Iterations (iters)'}, {id:'proxy', label:optimizeEditorAdapter.isV9 ? 'Completed GPU candidates (controller quota)' : 'GPU proxy evaluations'}, {id:'hours', label:'Hours'}]);
    field(row, 'run-iters', optimizeEditorAdapter.isV9 ? 'Native candidates per run' : 'Iterations per run', 'number', 100000, {min:1, max:10000000, step:1}, 4);
    field(row, 'run-proxy', optimizeEditorAdapter.isV9 ? 'Completed GPU candidates per run' : 'Proxy evaluations per run', 'number', 100000, {min:1, max:1000000000, step:1}, 4);
    field(row, 'run-hours', 'Hours per run', 'number', 1, {min:.001, max:168, step:'any'}, 4);
    row = grid(limits);
    field(row, 'rounds', 'Maximum completed rounds', 'number', '', {min:1, max:200, step:1, required:true});
    field(row, 'runs', 'Maximum optimizer attempts', 'number', 10, {min:1, max:200});
    field(row, 'hours', 'Total loop hours', 'number', '', {min:.1, max:168, step:'any'});
    field(row, 'parallel', 'Parallel variants', 'number', 1, {min:1, max:16});
    field(row, 'patience', 'Cycles without improvement', 'number', 3, {min:1, max:100});
    row = grid(limits);
    field(row, 'validations', optimizeEditorAdapter.isV9 ? 'Independent training backtests (total)' : 'CPU training validation budget', 'number', 30, {min:1, max:1000}, 4);
    row=grid(limits);
    var startupReplace=field(row,'startup-replace','Automatically replace stalled image downloads','checkbox',undefined,undefined,4);
    var startupLabel=startupReplace.closest('.form-group').querySelector('label');startupLabel.dataset.tip='After 5 minutes without verified image download progress, end this rental and retry on another machine. Existing budget, deadline and attempt limits still apply.';startupLabel.tabIndex=0;
    startupReplace.addEventListener('change',executionSummary);
    field(row,'startup-limit','Maximum automatic startup replacements','number',5,{min:1,max:5,step:1},4);

    var aiEvidence=section(form,'AI evidence and limits');row=grid(aiEvidence);
    field(row,'historical-advice','Use historical optimizer advice','checkbox',undefined,undefined,4).checked=true;
    field(row,'ai-token-limit','Token limit per AI decision','number','',{min:1,step:1},4);
    field(row,'ai-usd-limit','USD limit per AI decision (paid models)','number','',{min:.000001,step:'any'},4);
    field(row,'ai-decision-time','Optional decision timeout (seconds)','number','',{min:1,step:1},4);
    field(row,'ai-call-time','Optional HTTP call timeout (seconds)','number','',{min:1,step:1},4);
    field(row,'ai-confirm','Confirm paid decision limits','checkbox',undefined,undefined,4);

    var startBar = element('div', undefined, 'loop-start-bar'); form.appendChild(startBar);
    startBar.appendChild(element('span','Queue authorizes automatic config changes, jobs and AI usage.','muted-line'));var save=button(startBar,'Save',function(){saveDefinition(false);});save.id='loop-save';var cancel=button(startBar,'Cancel',function(){editorGeneration++;optionsGeneration++;editorLoading=false;resetGpuCheck();if(defaultsRequest)defaultsRequest.abort();editorVisible=false;workflow.draft=null;persistWorkflow();editorLocation();renderWorkflow();});
    var start = element('button','Save & Queue','btn primary'); start.id = 'loop-start'; start.type = 'submit'; startBar.appendChild(start);
    var loopMessage=element('p', '', 'loop-error');loopMessage.id='loop-message';root.insertBefore(loopMessage,root.firstChild);
    makeReportDialog();
    form.addEventListener('submit', function (event) { event.preventDefault(); saveDefinition(true); });
    ['input','change'].forEach(function (event) { form.addEventListener(event, function () { formEdited = true; setupGeneration++; saveNavigation();saveDraft();byId('setup-source').textContent='Edited';scheduleStudyPreview(); }); });
    byId('config').addEventListener('change', function () { editorSource=null;sourceDefaults=null;sourceDigest=null;
      var generation=editorGeneration;
      editorLoading=true;uiError='';options.config_defaults=null;showConfigValues();syncStart();showMessages();
      loadOptions().then(function(loaded){
        if(!loaded || generation!==editorGeneration)return;
        editorLoading=false;checkGpu();saveDraft();showMessages();
      }).catch(function(exc){if(generation===editorGeneration && exc.name!=='AbortError'){editorLoading=false;byId('config').value='';syncStart();error(exc);}});
     });
    byId('coins').addEventListener('input', showConfigValues); byId('positions').addEventListener('input', showConfigValues);
    window.addEventListener('pbgui:ai-action-completed', function () { if (isLoopPanel()) refreshOptions().catch(error); });
    direction.addEventListener('change', syncDirection); syncDirection();
    byId('hours').addEventListener('input', function () { hoursEdited = true; syncRunLimit(); });
    runMode.addEventListener('change', syncRunLimit); syncRunLimit();
    byId('execution').addEventListener('change', function () { checkGpu();executionSummary(); if (this.value === 'vast' && Number(byId('hours').value) > Number(byId('hours').max)) byId('hours').value = byId('hours').max; syncRunLimit(); syncStart(); });
    selected = new URL(location.href).searchParams.get('loop_id') || workflow.selected || '';selectedDefinitions=new Set(workflow.config_selection||[]);selectedRuns=new Set(workflow.run_selection|| (selected?[selected]:[]));expanded=new Set(workflow.expanded||[]);syncContext();
    var reportUrl=new URL(location.href);reportView=['cycle','initial','run'].includes(reportUrl.searchParams.get('loop_view'))?reportUrl.searchParams.get('loop_view'):'';reportRound=/^\d{1,4}$/.test(reportUrl.searchParams.get('loop_cycle')||'')?Number(reportUrl.searchParams.get('loop_cycle')):0;reportTab=Object.keys(tabNames).includes(reportUrl.searchParams.get('loop_tab'))?reportUrl.searchParams.get('loop_tab'):'overview';diffOperation=/^[0-9a-f]{32}$/.test(reportUrl.searchParams.get('loop_variant')||'')?reportUrl.searchParams.get('loop_variant'):'';diffBaseline=/^(initial|[0-9a-f]{32})$/.test(reportUrl.searchParams.get('loop_compare')||'')?reportUrl.searchParams.get('loop_compare'):'';
    document.addEventListener('visibilitychange', function () { if (!document.hidden) { auxiliaryBlocked.clear();if (isLoopPanel()) refreshOptions().catch(error); watch(); } }); window.addEventListener('hashchange', function () { if (isLoopPanel()) { refreshOptions().catch(error); watch(); } });
    window.addEventListener('pagehide', function (event) { saveLoopScroll();editorGeneration++;setupGeneration++;listGeneration++;optionsReady=null;editorLoading=false;resetGpuCheck();cancelLoopReads();clearInterval(queueFeedbackTimer);queueFeedbackTimer=null;clearTimeout(queueFeedbackExpiry);queueFeedbackExpiry=null;clearInterval(continuationTimer);continuationTimer=null;recoveryActions.clear();if(reportWindow){if(event.persisted)reportWindow.cancel();else reportWindow.dispose();} stopped = true; if(rentalBillingRequest)rentalBillingRequest.abort();rentalBillingChecked=0;resetDiff();reportSignature=''; clearTimeout(timer); watchGeneration++; generation++; optionsGeneration++; });
    window.addEventListener('pageshow', function (event) { if (event.persisted) { stopped = false;if(queueFeedback&&queueFeedback.pending)setQueueFeedback(queueFeedback.text,true);else setQueueFeedback('',false);if(continuing&&continuationTick){clearInterval(continuationTimer);continuationTimer=setInterval(continuationTick,1000);}updateRecoveryFeedback();loopRenderStarted=performance.now();pollAgain=!!pollFlight;refreshOptions().catch(error);if(editorVisible)checkGpu();watch(); } });
    var mountGeneration=editorGeneration;
    refreshOptions().then(async function(){
      if(mountGeneration!==editorGeneration || stopped)return;
      if(workflow.draft && new URL(location.href).searchParams.has('loop_edit')){var draft=workflow.draft;editorSource=draft.source;sourceDefaults=draft.defaults;sourceDigest=draft.digest || null;editingName=draft.editing_name;editingRevision=draft.revision;editingQueue=draft.queue_id||'';byId('name').value=draft.name;if(await loadSettings({settings:draft.settings}) && mountGeneration===editorGeneration)showEditor(false);}
    }).catch(error);watch();
    function finishSelection(){document.querySelectorAll('[data-selecting]').forEach(function(table){delete table.dataset.selecting;delete table._loop_range;});persistWorkflow();syncContext();}
    document.addEventListener('pointerup',finishSelection);document.addEventListener('pointercancel',finishSelection);window.addEventListener('blur',finishSelection);
    var nativeObserver=new MutationObserver(syncContext);['configs-tbody','queue-tbody','results-tbody'].forEach(function(id){var node=document.getElementById(id);if(node)nativeObserver.observe(node,{childList:true,subtree:true,attributes:true,attributeFilter:['class']});});window.addEventListener('pagehide',function(event){if(!event.persisted)nativeObserver.disconnect();});
    document.addEventListener('click',function(){queueMicrotask(syncContext);});
    document.addEventListener('keydown',function(){queueMicrotask(syncContext);});
    var nativeLogPanel=document.getElementById('log-panel'),nativeLogObserver=new MutationObserver(function(){if((logOperation || logOpening) && !nativeLogPanel.classList.contains('visible'))clearNativeLog();});
    nativeLogObserver.observe(nativeLogPanel,{attributes:true,attributeFilter:['class']});
    window.addEventListener('pagehide',function(event){logGeneration++;logOpening=false;if(!event.persisted)nativeLogObserver.disconnect();});

  }
  window.PBGuiLoopOptimizer = {mount:mount,onPanel:onPanel,createFromSource:createFromSource,whenInitialViewReady:whenInitialViewReady};
}());
