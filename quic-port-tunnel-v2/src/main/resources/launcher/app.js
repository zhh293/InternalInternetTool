(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };
  var TOKEN = new URLSearchParams(window.location.search).get('token') || '';
  var REDUCED = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  var state = {
    schema: null,
    config: null,
    status: null,
    controls: {},
    wrappers: {},
    busy: false,
    locked: false,
    lastLogs: null,
    toastTimer: null
  };

  /* ---------------- helpers ---------------- */

  function getPath(object, path) {
    if (!object) return undefined;
    var parts = path.split('.');
    var current = object;
    for (var i = 0; i < parts.length; i++) {
      if (current == null || typeof current !== 'object') return undefined;
      current = current[parts[i]];
    }
    return current;
  }

  function setPath(object, path, value) {
    var parts = path.split('.');
    var current = object;
    for (var i = 0; i < parts.length - 1; i++) {
      if (current[parts[i]] == null || typeof current[parts[i]] !== 'object') current[parts[i]] = {};
      current = current[parts[i]];
    }
    current[parts[parts.length - 1]] = value;
  }

  function safeId(path) {
    return 'f-' + String(path).replace(/[^A-Za-z0-9_-]/g, '-');
  }

  function setMode(mode) {
    document.body.dataset.mode = mode;
    var labels = {
      boot: 'LOADING', idle: 'STOPPED', running: 'RUNNING', busy: 'WORKING',
      error: 'ERROR', locked: 'LOCKED'
    };
    $('live-text').textContent = labels[mode] || mode.toUpperCase();
  }

  function setText(id, value) {
    var node = $(id);
    if (!node) return;
    var text = value == null ? '' : String(value);
    if (node.textContent !== text) node.textContent = text;
  }

  function isServer() {
    return !!(state.schema && state.schema.role === 'server');
  }

  function isOps() {
    return !!(state.schema && state.schema.role === 'ops');
  }

  function roleName() {
    if (isOps()) return '隧道';
    return isServer() ? '服务端' : '客户端';
  }

  function applyRoleCopy(schema) {
    var ops = !!(schema && schema.role === 'ops');
    var server = !!(schema && schema.role === 'server');
    var title = ops ? 'One-Click Ops' : (server ? 'Server Launcher' : 'Client Launcher');
    var role = ops ? '隧道' : (server ? '服务端' : '客户端');
    document.title = 'Port Tunnel · ' + title;
    setText('brand-title', title);
    setText('role-chip', ops ? 'OPS LAUNCHER' : (server ? 'SERVER LAUNCHER' : 'LOCAL LAUNCHER'));
    setText('ribbon-label', ops ? 'OPS' : (server ? 'SERVER' : 'CLIENT'));
    setText('run-title', ops ? '一键部署与启动' : ('本地' + role));
    setText('start-btn', ops ? '一键部署并启动' : ('一键启动' + role));
    setText('stop-btn', ops ? '停止全部' : ('停止' + role));
    setText('status-state-label', ops ? '运行状态' : (role + '状态'));
    setText('panel-link', '打开' + role + '观测面板 ↗');
    setText('logs-title', ops ? '运行日志' : (role + '日志'));
    var aria = $('logs');
    if (aria) aria.setAttribute('aria-label', role + '运行日志');
    setText('footer-brand', 'PORT TUNNEL · ' + title.toUpperCase());
    var foot = $('form-foot');
    if (foot) {
      foot.innerHTML = '';
      if (ops) {
        foot.appendChild(document.createTextNode('字段默认值与校验来自客户端/服务端配置解析器；带 '));
        var strong = document.createElement('b');
        strong.textContent = '必填';
        foot.appendChild(strong);
        foot.appendChild(document.createTextNode(' 标记的项不能为空。保存会生成工作目录的 '));
        var c1 = document.createElement('code');
        c1.textContent = 'client.yml';
        foot.appendChild(c1);
        foot.appendChild(document.createTextNode(' / '));
        var c2 = document.createElement('code');
        c2.textContent = 'server.yml';
        foot.appendChild(c2);
        foot.appendChild(document.createTextNode('，并在点击“一键部署并启动”时上传远端；观测面板默认不启动。'));
      } else {
        foot.appendChild(document.createTextNode('字段说明、默认值与范围来自' + role + '配置解析器；带 '));
        var strong2 = document.createElement('b');
        strong2.textContent = '必填';
        foot.appendChild(strong2);
        foot.appendChild(document.createTextNode(' 标记的项不能为空。配置文件写入工作目录的 '));
        var code = document.createElement('code');
        code.textContent = server ? 'server.yml' : 'client.yml';
        foot.appendChild(code);
        foot.appendChild(document.createTextNode('，凭据与身份文件内容不会回显到页面。'));
      }
    }
    var tips = $('tips-list');
    if (tips) {
      tips.innerHTML = '';
      var items = ops ? [
        'SSH 私钥需本机准备（可导入一次，或填写已有路径/使用 ~/.ssh 默认密钥）；服务端身份 identity.p12 和客户端凭据无需手工导入：保存/启动时优先从远端现有部署获取，否则自动生成并与服务端对齐，公钥也会自动导出。',
        '客户端 clientId、凭据内容、授权协议/端口必须与服务端 clients 一致；保存时会自动校验两端对齐。',
        '点击“一键部署并启动”会自动上传 build/classes、lib、配置与凭据，重启远端服务端，然后启动本机客户端。',
        '本模式不启动客户端/服务端观测面板：生成的 client.yml 和 server.yml 均不包含 panel 段，避免端口占用。'
      ] : (server ? [
        '客户端授权中的 clientId、凭据文件内容、授权协议与端口必须与客户端一致。',
        '身份文件为 PKCS#12（含私钥与证书，别名 tunnel）；用 public-key 导出公钥交给客户端。',
        '同一 clientId 的 sessionsPerClient 需与客户端 connections 保持一致。',
        '服务端观测面板默认监听 127.0.0.1:9090；若启用，请避免与映射公网端口冲突。'
      ] : [
        '服务端部署参数需与这里一致：transport、maxDatagram、clientId 与凭据、授权端口，以及 sessionsPerClient 与 connections。',
        '公钥文件来自服务端 public-key identity.p12 server-public.pem。',
        '服务端凭据文件内容须与客户端凭据文件一致。',
        '客户端观测面板默认监听 127.0.0.1:9091，启动后可从左侧按钮打开。'
      ]);
      items.forEach(function (text) {
        var li = document.createElement('li');
        li.textContent = text;
        tips.appendChild(li);
      });
    }
  }

  function api(path, options) {
    options = options || {};
    var headers = Object.assign({ 'Accept': 'application/json' }, options.headers || {});
    if (TOKEN) headers['X-Panel-Token'] = TOKEN;
    var init = {
      method: options.method || 'GET',
      headers: headers,
      credentials: 'same-origin',
      cache: 'no-store'
    };
    if (options.body !== undefined) {
      headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(options.body);
    }
    return fetch(path, init).then(function (response) {
      return response.text().then(function (text) {
        var data = null;
        if (text) {
          try { data = JSON.parse(text); } catch (error) { data = null; }
        }
        return { ok: response.ok, status: response.status, data: data || {} };
      });
    });
  }

  function showToast(message, kind) {
    var node = $('toast');
    node.hidden = false;
    node.className = 'toast' + (kind ? ' ' + kind : '');
    node.textContent = message || '';
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(function () { node.hidden = true; }, kind === 'error' ? 10000 : 6000);
  }

  function setLocked() {
    state.locked = true;
    setMode('locked');
    setText('ribbon-main', '面板令牌被拒绝 — 请使用 ?token=<令牌> 重新打开');
    setText('ribbon-meta', '');
    updateButtons();
    showToast('面板令牌无效或缺失', 'error');
  }

  function weekdayClock() {
    var date = new Date();
    return [date.getHours(), date.getMinutes(), date.getSeconds()]
      .map(function (part) { return String(part).padStart(2, '0'); }).join(':');
  }

  /* ---------------- schema / form ---------------- */

  function badgeFor(def) {
    var span = document.createElement('span');
    if (def.required) {
      span.className = 'badge required';
      span.textContent = '必填';
    } else if (def.requiredLabel) {
      span.className = 'badge conditional';
      span.textContent = def.requiredLabel;
    } else {
      span.className = 'badge optional';
      span.textContent = '可选';
    }
    return span;
  }

  function helpFor(def) {
    var parts = [];
    if (def.help) parts.push(def.help);
    var meta = [];
    if (def.type === 'checkbox') {
      if (def.default !== undefined && def.default !== null) {
        meta.push('默认 ' + (def.default ? '启用' : '关闭'));
      }
    } else if (def.type === 'number') {
      if (def.min !== undefined && def.max !== undefined) {
        meta.push('范围 ' + def.min + '–' + def.max + (def.unit ? ' ' + def.unit : ''));
      }
      if (def.default !== undefined && def.default !== null && def.default !== '') {
        meta.push('默认 ' + def.default);
      }
    } else if (def.default !== undefined && def.default !== null && def.default !== '') {
      meta.push('默认 ' + def.default);
    }
    if (meta.length) parts.push('（' + meta.join(' · ') + '）');
    return parts.join(' ');
  }

  function buildControl(def, path, value) {
    var control;
    if (def.type === 'select') {
      control = document.createElement('select');
      (def.options || []).forEach(function (option) {
        var item = document.createElement('option');
        item.value = option.value;
        item.textContent = option.label || option.value;
        control.appendChild(item);
      });
      var initial = value === undefined || value === null || value === '' ? def.default : value;
      control.value = String(initial);
      if (control.value !== String(initial) && control.options.length) control.value = control.options[0].value;
    } else if (def.type === 'number') {
      control = document.createElement('input');
      control.type = 'number';
      control.step = '1';
      if (def.min !== undefined) control.min = String(def.min);
      if (def.max !== undefined) control.max = String(def.max);
      if (def.placeholder) control.placeholder = def.placeholder;
      control.inputMode = 'numeric';
      control.value = value === undefined || value === null ? '' : String(value);
    } else {
      control = document.createElement('input');
      control.type = 'text';
      control.spellcheck = false;
      if (def.placeholder) control.placeholder = def.placeholder;
      control.value = value === undefined || value === null ? '' : String(value);
    }
    control.id = safeId(path);
    control.dataset.control = 'true';
    control.dataset.path = path;
    return control;
  }

  function fileToBase64(file) {
    return file.arrayBuffer().then(function (buffer) {
      var bytes = new Uint8Array(buffer);
      var binary = '';
      var chunk = 0x8000;
      for (var i = 0; i < bytes.length; i += chunk) {
        binary += String.fromCharCode.apply(null, bytes.subarray(i, i + chunk));
      }
      return btoa(binary);
    });
  }

  function readImportContent(file, kind) {
    if (kind === 'identity') return fileToBase64(file);
    return file.text();
  }

  function appendImport(row, def, control, fileNameProvider) {
    var importButton = document.createElement('button');
    importButton.type = 'button';
    importButton.className = 'import-btn';
    importButton.textContent = '导入文件';
    var fileInput = document.createElement('input');
    fileInput.type = 'file';
    fileInput.hidden = true;
    fileInput.accept = def.importKind === 'publicKey' ? '.pem,.pub,.txt'
      : def.importKind === 'identity' ? '.p12,.pfx'
      : def.importKind === 'sshKey' ? '.pem,.key,*' : '.txt,.token';
    bindImport(importButton, fileInput, def.importKind, control, fileNameProvider);
    row.appendChild(importButton);
    row.appendChild(fileInput);
  }

  function bindImport(button, fileInput, kind, textInput, fileNameProvider) {
    button.addEventListener('click', function () {
      fileInput.value = '';
      fileInput.click();
    });
    fileInput.addEventListener('change', function () {
      var file = fileInput.files && fileInput.files[0];
      if (!file) return;
      var limit = kind === 'identity' ? 128 * 1024 : 65536;
      if (file.size > limit) {
        showToast('文件超过 ' + (limit / 1024) + ' KiB 导入上限', 'error');
        return;
      }
      readImportContent(file, kind).then(function (content) {
        var payload = { kind: kind, content: content };
        if (typeof fileNameProvider === 'function') {
          var suggested = fileNameProvider();
          if (suggested) payload.fileName = suggested;
        }
        return api('/api/import', { method: 'POST', body: payload });
      }).then(function (result) {
        if (result.ok && result.data.path) {
          textInput.value = result.data.path;
          textInput.dispatchEvent(new Event('input', { bubbles: true }));
          showToast('已导入为 ' + result.data.path, 'ok');
        } else {
          showToast(result.data.message || '文件导入失败', 'error');
        }
      }).catch(function () {
        showToast('文件导入失败：网络请求异常', 'error');
      });
    });
  }

  function createField(def, value) {
    var wrapper = document.createElement('div');
    wrapper.className = 'field' + (def.type === 'checkbox' ? ' field-check' : '');
    wrapper.dataset.path = def.path;
    state.wrappers[def.path] = wrapper;

    if (def.type === 'checkbox') {
      var checkLabel = document.createElement('label');
      checkLabel.className = 'check';
      var box = document.createElement('input');
      box.type = 'checkbox';
      box.id = safeId(def.path);
      box.dataset.control = 'true';
      box.dataset.path = def.path;
      box.checked = value === true || value === 'true';
      var wording = document.createElement('span');
      wording.textContent = def.label;
      checkLabel.appendChild(box);
      checkLabel.appendChild(wording);
      checkLabel.appendChild(badgeFor(def));
      wrapper.appendChild(checkLabel);
      state.controls[def.path] = box;
    } else {
      var labelRow = document.createElement('div');
      labelRow.className = 'field-label';
      var label = document.createElement('label');
      label.htmlFor = safeId(def.path);
      label.textContent = def.label;
      labelRow.appendChild(label);
      labelRow.appendChild(badgeFor(def));
      wrapper.appendChild(labelRow);

      var row = document.createElement('div');
      row.className = 'control-row';
      var control = buildControl(def, def.path, value);
      row.appendChild(control);
      if (def.unit) {
        var unit = document.createElement('span');
        unit.className = 'unit';
        unit.textContent = def.unit;
        row.appendChild(unit);
      }
      if (def.type === 'path' && def.importKind) {
        appendImport(row, def, control);
      }
      wrapper.appendChild(row);
      state.controls[def.path] = control;
    }

    var help = document.createElement('p');
    help.className = 'help';
    help.textContent = helpFor(def);
    wrapper.appendChild(help);

    var error = document.createElement('p');
    error.className = 'field-error';
    error.hidden = true;
    wrapper.appendChild(error);
    return wrapper;
  }

  function createSectionCard(group) {
    var card = document.createElement('section');
    card.className = 'card';
    card.dataset.group = group.id;
    var head = document.createElement('header');
    head.className = 'card-head';
    var titleWrap = document.createElement('div');
    var kicker = document.createElement('p');
    kicker.className = 'card-kicker';
    kicker.textContent = group.id.toUpperCase();
    var heading = document.createElement('h2');
    heading.textContent = group.title;
    titleWrap.appendChild(kicker);
    titleWrap.appendChild(heading);
    head.appendChild(titleWrap);
    card.appendChild(head);
    var description = document.createElement('p');
    description.className = 'card-desc';
    description.textContent = group.description || '';
    card.appendChild(description);
    card.__head = head;
    return card;
  }

  function buildMappingsSection(group, mappings) {
    var card = createSectionCard(group);
    var namespace = group.namespace || '';
    var pathPrefix = namespace ? namespace + '.' : '';
    var actions = document.createElement('div');
    actions.className = 'mapping-head-actions';
    var count = document.createElement('span');
    count.className = 'count-chip';
    count.id = 'mapping-count';
    count.textContent = '0';
    var add = document.createElement('button');
    add.type = 'button';
    add.className = 'btn btn-small';
    add.id = 'add-mapping';
    add.textContent = '＋ 添加映射';
    actions.appendChild(count);
    actions.appendChild(add);
    card.__head.appendChild(actions);

    var rows = document.createElement('div');
    rows.id = 'mapping-rows';
    card.appendChild(rows);

    var hint = document.createElement('p');
    hint.className = 'mapping-hint';
    hint.textContent = '必填：id（仅字母、数字、下划线、短横线，1–64 字符且唯一）、protocol（TCP/UDP）、'
      + 'remotePort（1–65535）、localAddress（host:port）。至少 1 条，最多由 limits.mappings 控制（默认 128）。';
    card.appendChild(hint);

    var schema = state.schema;
    function defaults() {
      var mapping = { id: '', protocol: 'tcp', remotePort: '', localAddress: '' };
      if (schema.mappings && schema.mappings.default) {
        Object.keys(schema.mappings.default).forEach(function (key) {
          mapping[key] = schema.mappings.default[key];
        });
      }
      return mapping;
    }

    function render(list) {
      Object.keys(state.wrappers).forEach(function (key) {
        if (key.indexOf('mappings[') === 0 || key.indexOf('.mappings[') >= 0) delete state.wrappers[key];
      });
      rows.innerHTML = '';
      var values = Array.isArray(list) && list.length ? list : [defaults()];
      count.textContent = String(values.length);
      values.forEach(function (item, index) {
        var row = document.createElement('div');
        row.className = 'mapping-row';
        row.dataset.row = String(index);
        (schema.mappings.fields || []).forEach(function (def) {
          var dataPath = pathPrefix + 'mappings[' + index + '].' + def.path;
          var cell = document.createElement('div');
          cell.className = 'mapping-cell field';
          cell.dataset.path = dataPath;
          state.wrappers[dataPath] = cell;

          var label = document.createElement('label');
          label.htmlFor = safeId(dataPath);
          label.appendChild(document.createTextNode(def.label));
          label.appendChild(badgeFor(def));
          cell.appendChild(label);

          var value = item && typeof item === 'object' ? item[def.path] : '';
          if (value === undefined || value === null) value = def.default;
          var control = buildControl(def, dataPath, value);
          control.dataset.mappingField = def.path;
          cell.appendChild(control);

          var error = document.createElement('p');
          error.className = 'field-error';
          error.hidden = true;
          cell.appendChild(error);
          row.appendChild(cell);
        });
        var remove = document.createElement('button');
        remove.type = 'button';
        remove.className = 'mapping-remove';
        remove.textContent = '移除';
        remove.disabled = values.length <= 1;
        remove.addEventListener('click', function () {
          var current = collectMappingRows();
          current.splice(index, 1);
          if (current.length === 0) current.push(defaults());
          render(current);
        });
        row.appendChild(remove);
        rows.appendChild(row);
      });
    }

    add.addEventListener('click', function () {
      var current = collectMappingRows();
      current.push(defaults());
      render(current);
    });
    render(mappings && mappings.length ? mappings : [defaults()]);
    return card;
  }

  function collectMappingRows() {
    var result = [];
    var rows = document.querySelectorAll('#mapping-rows .mapping-row');
    Array.prototype.forEach.call(rows, function (row) {
      var item = { id: '', protocol: 'tcp', remotePort: '', localAddress: '' };
      var controls = row.querySelectorAll('[data-mapping-field]');
      Array.prototype.forEach.call(controls, function (control) {
        var key = control.dataset.mappingField;
        var value = control.value.trim();
        if (key === 'remotePort') {
          if (value !== '') {
            var number = Number(value);
            item[key] = Number.isFinite(number) ? number : value;
          } else {
            item[key] = '';
          }
        } else {
          item[key] = value;
        }
      });
      result.push(item);
    });
    return result;
  }

  function normalizeClients(input) {
    if (Array.isArray(input)) return input;
    if (input && typeof input === 'object') {
      return Object.keys(input).map(function (name) {
        var item = input[name] || {};
        return {
          name: name,
          credentialFile: item.credentialFile || './client.token',
          protocols: Array.isArray(item.protocols) ? item.protocols.join(', ') : (item.protocols || 'tcp'),
          ports: Array.isArray(item.ports) ? item.ports.join(', ') : (item.ports || '')
        };
      });
    }
    return [];
  }

  function buildClientsSection(group, clients) {
    var card = createSectionCard(group);
    var namespace = group.namespace || '';
    var pathPrefix = namespace ? namespace + '.' : '';
    var actions = document.createElement('div');
    actions.className = 'mapping-head-actions';
    var count = document.createElement('span');
    count.className = 'count-chip';
    count.id = 'client-count';
    count.textContent = '0';
    var add = document.createElement('button');
    add.type = 'button';
    add.className = 'btn btn-small';
    add.id = 'add-client';
    add.textContent = '＋ 添加授权';
    actions.appendChild(count);
    actions.appendChild(add);
    card.__head.appendChild(actions);

    var rows = document.createElement('div');
    rows.id = 'client-rows';
    card.appendChild(rows);

    var hint = document.createElement('p');
    hint.className = 'mapping-hint';
    hint.textContent = '必填：clientId（字母、数字、下划线、短横线，1–64 字符且唯一）、credentialFile（凭据文件内容与客户端一致）、'
      + 'protocols（tcp/udp）、ports（单端口或 start-end 范围，逗号分隔）。至少 1 个授权。';
    card.appendChild(hint);

    var schema = state.schema;
    function defaults() {
      var client = { name: '', credentialFile: './client.token', protocols: 'tcp', ports: '' };
      if (schema.clients && schema.clients.default) {
        Object.keys(schema.clients.default).forEach(function (key) {
          client[key] = schema.clients.default[key];
        });
      }
      return client;
    }

    function render(list) {
      Object.keys(state.wrappers).forEach(function (key) {
        if (key.indexOf('clients[') === 0 || key.indexOf('.clients[') >= 0) delete state.wrappers[key];
      });
      rows.innerHTML = '';
      var values = Array.isArray(list) && list.length ? list : [defaults()];
      count.textContent = String(values.length);
      values.forEach(function (item, index) {
        var row = document.createElement('div');
        row.className = 'mapping-row client-row';
        row.dataset.row = String(index);
        ((schema.clients && schema.clients.fields) || []).forEach(function (def) {
          var dataPath = pathPrefix + 'clients[' + index + '].' + def.path;
          var cell = document.createElement('div');
          cell.className = 'mapping-cell field';
          cell.dataset.path = dataPath;
          state.wrappers[dataPath] = cell;

          var label = document.createElement('label');
          label.htmlFor = safeId(dataPath);
          label.appendChild(document.createTextNode(def.label));
          label.appendChild(badgeFor(def));
          cell.appendChild(label);

          var value = item && typeof item === 'object' ? item[def.path] : undefined;
          if (Array.isArray(value)) value = value.join(', ');
          if (value === undefined || value === null) value = def.default;
          var control = buildControl(def, dataPath, value);
          control.dataset.clientField = def.path;
          var controlRow = document.createElement('div');
          controlRow.className = 'control-row';
          controlRow.appendChild(control);
          if (def.type === 'path' && def.importKind) {
            var fileNameProvider = def.path === 'credentialFile' ? function () {
              var nameControl = row.querySelector('[data-client-field="name"]');
              return nameControl ? nameControl.value.trim() : '';
            } : undefined;
            appendImport(controlRow, def, control, fileNameProvider);
          }
          cell.appendChild(controlRow);

          var help = document.createElement('p');
          help.className = 'help';
          help.textContent = helpFor(def);
          cell.appendChild(help);

          var error = document.createElement('p');
          error.className = 'field-error';
          error.hidden = true;
          cell.appendChild(error);
          row.appendChild(cell);
        });
        var remove = document.createElement('button');
        remove.type = 'button';
        remove.className = 'mapping-remove';
        remove.textContent = '移除';
        remove.disabled = values.length <= 1;
        remove.addEventListener('click', function () {
          var current = collectClientRows();
          current.splice(index, 1);
          if (current.length === 0) current.push(defaults());
          render(current);
        });
        row.appendChild(remove);
        rows.appendChild(row);
      });
    }

    add.addEventListener('click', function () {
      var current = collectClientRows();
      current.push(defaults());
      render(current);
    });
    render(normalizeClients(clients));
    return card;
  }

  function collectClientRows() {
    var result = [];
    var rows = document.querySelectorAll('#client-rows .client-row');
    Array.prototype.forEach.call(rows, function (row) {
      var item = { name: '', credentialFile: './client.token', protocols: 'tcp', ports: '' };
      var controls = row.querySelectorAll('[data-client-field]');
      Array.prototype.forEach.call(controls, function (control) {
        item[control.dataset.clientField] = control.value.trim();
      });
      result.push(item);
    });
    return result;
  }

  function buildForm(schema, config) {
    state.schema = schema;
    state.config = config;
    state.controls = {};
    state.wrappers = {};
    applyRoleCopy(schema);
    $('sections').innerHTML = '';

    (schema.groups || []).forEach(function (group) {
      if (group.kind === 'mappings' || group.id === 'mappings') {
        var mappingList = group.namespace ? getPath(config, group.namespace + '.mappings') : config.mappings;
        $('sections').appendChild(buildMappingsSection(group, mappingList));
        return;
      }
      if (group.kind === 'clients' || group.id === 'clients') {
        var clientList = group.namespace ? getPath(config, group.namespace + '.clients') : config.clients;
        $('sections').appendChild(buildClientsSection(group, clientList));
        return;
      }
      var card = createSectionCard(group);
      var grid = document.createElement('div');
      grid.className = 'fields-grid';
      (schema.fields || []).forEach(function (def) {
        if (def.group !== group.id) return;
        var value = getPath(config, def.path);
        if (value === undefined) value = def.default;
        grid.appendChild(createField(def, value));
      });
      card.appendChild(grid);
      $('sections').appendChild(card);
    });

    bindPanelToggle();
    var transportControls = [];
    Object.keys(state.controls).forEach(function (path) {
      if (path === 'transport' || /\.transport$/.test(path)) transportControls.push(state.controls[path]);
    });
    if (transportControls.length) {
      var syncTransport = function () {
        var picked = null;
        if (state.controls['client.transport']) picked = state.controls['client.transport'];
        else if (state.controls['transport']) picked = state.controls['transport'];
        else picked = transportControls[0];
        $('transport-chip').textContent = String((picked && picked.value) || 'quic').toUpperCase();
      };
      transportControls.forEach(function (control) { control.addEventListener('change', syncTransport); });
      syncTransport();
    }
  }

  function bindPanelToggle() {
    var enabled = state.controls['panel.enabled'];
    if (!enabled) return;
    var sync = function () {
      var on = enabled.checked;
      ['panel.listen', 'panel.tokenFile', 'panel.refreshMillis'].forEach(function (path) {
        var control = state.controls[path];
        if (control) control.disabled = !on;
        var wrapper = state.wrappers[path];
        if (wrapper) wrapper.classList.toggle('is-disabled', !on);
      });
    };
    enabled.addEventListener('change', sync);
    sync();
  }

  function collectForm() {
    var result = {};
    (state.schema.fields || []).forEach(function (def) {
      var control = state.controls[def.path];
      if (!control) return;
      var value;
      if (def.type === 'checkbox') {
        value = control.checked;
      } else if (def.type === 'number') {
        var raw = control.value.trim();
        if (raw === '') {
          value = '';
        } else {
          var number = Number(raw);
          value = Number.isFinite(number) ? number : raw;
        }
      } else {
        value = control.value.trim();
      }
      setPath(result, def.path, value);
    });
    if (isServer()) result.clients = collectClientRows();
    else if (isOps()) {
      setPath(result, 'client.mappings', collectMappingRows());
      setPath(result, 'server.clients', collectClientRows());
    } else result.mappings = collectMappingRows();
    return result;
  }

  /* ---------------- errors ---------------- */

  function clearErrors() {
    Array.prototype.forEach.call(document.querySelectorAll('.field.invalid'), function (node) {
      node.classList.remove('invalid');
    });
    Array.prototype.forEach.call(document.querySelectorAll('.field-error'), function (node) {
      node.hidden = true;
      node.textContent = '';
    });
    var box = $('form-errors');
    box.hidden = true;
    box.innerHTML = '';
  }

  function showErrors(errors) {
    clearErrors();
    var globals = [];
    var first = null;
    (errors || []).forEach(function (item) {
      var path = item.field || '';
      var message = item.message || '配置无效';
      var wrapper = state.wrappers[path];
      if (wrapper) {
        wrapper.classList.add('invalid');
        var node = wrapper.querySelector('.field-error');
        if (node) {
          node.textContent = message;
          node.hidden = false;
        }
        if (!first) first = wrapper;
      } else {
        globals.push((path ? path + '：' : '') + message);
      }
    });
    if (globals.length) {
      var box = $('form-errors');
      box.hidden = false;
      box.textContent = '';
      var title = document.createElement('strong');
      title.textContent = '还有以下配置问题：';
      box.appendChild(title);
      var list = document.createElement('ul');
      globals.forEach(function (message) {
        var li = document.createElement('li');
        li.textContent = message;
        list.appendChild(li);
      });
      box.appendChild(list);
    }
    if (first) {
      first.scrollIntoView({ behavior: REDUCED ? 'auto' : 'smooth', block: 'center' });
      var input = first.querySelector('input, select');
      if (input) try { input.focus({ preventScroll: true }); } catch (error) { input.focus(); }
    }
  }

  /* ---------------- actions ---------------- */

  function updateButtons() {
    var running = !!(state.status && state.status.running);
    if (isOps()) {
      $('start-btn').disabled = state.busy || state.locked;
      $('stop-btn').disabled = state.busy || state.locked;
    } else {
      $('start-btn').disabled = state.busy || state.locked || running;
      $('stop-btn').disabled = state.busy || state.locked || !running;
    }
    $('save-btn').disabled = state.busy || state.locked;
  }

  function submit(path) {
    if (state.busy || state.locked) return;
    clearErrors();
    var form = collectForm();
    state.busy = true;
    setMode('busy');
    updateButtons();
    api(path, { method: 'POST', body: form }).then(function (result) {
      state.busy = false;
      if (result.ok) {
        if (result.data && result.data.config) state.config = result.data.config;
        showToast(path === '/api/start' ? (isOps() ? '已部署并启动' : roleName() + '已启动') : '配置已保存并通过校验', 'ok');
        refreshStatus();
        updateButtons();
      } else if (result.status === 401) {
        setLocked();
      } else {
        var data = result.data || {};
        if (Array.isArray(data.errors) && data.errors.length) showErrors(data.errors);
        showToast(data.message || ('请求失败（HTTP ' + result.status + '）'), 'error');
        setMode(state.status && state.status.running ? 'running' : 'error');
        updateButtons();
      }
    }).catch(function () {
      state.busy = false;
      setMode('error');
      updateButtons();
      showToast('网络请求失败，请确认启动面板进程仍在运行', 'error');
    });
  }

  function stopClient() {
    if (state.busy || state.locked) return;
    state.busy = true;
    setMode('busy');
    updateButtons();
    api('/api/stop', { method: 'POST' }).then(function (result) {
      state.busy = false;
      if (result.status === 401) {
        setLocked();
        return;
      }
      if (result.ok) {
        state.status = result.data;
        renderStatus();
        showToast(isOps() ? '已停止本地客户端与远端服务端' : roleName() + '已停止', 'ok');
      } else {
        showToast((result.data && result.data.message) || '停止失败', 'error');
        setMode('error');
      }
      updateButtons();
    }).catch(function () {
      state.busy = false;
      setMode('error');
      updateButtons();
      showToast('停止请求失败', 'error');
    });
  }

  /* ---------------- status ---------------- */

  function refreshStatus() {
    if (state.locked) return;
    api('/api/status').then(function (result) {
      if (result.status === 401) {
        setLocked();
        return;
      }
      if (!result.ok) return;
      state.status = result.data;
      renderStatus();
    }).catch(function () {
      // 保留上一帧，等待下次轮询
    });
  }

  function renderStatus() {
    var status = state.status || {};
    var running = !!status.running;
    if (!state.busy) setMode(running ? 'running' : 'idle');
    updateButtons();

    var pill = $('run-pill');
    pill.className = 'state-pill ' + (running ? 'ok' : (status.exitCode != null ? 'bad' : ''));
    pill.innerHTML = '<i></i><span>' + (running ? '运行中' : '已停止') + '</span>';

    setText('status-pid', running && status.pid != null ? status.pid : '—');
    setText('status-state', status.state || status.clientState || status.serverState || (running ? 'STARTING' : '—'));
    setText('status-exit', !running && status.exitCode != null ? status.exitCode : '—');
    setText('status-workdir', status.workDir || '—');
    setText('status-config', status.configPath || '—');

    var linkWrap = $('panel-link-wrap');
    var link = $('panel-link');
    if (running && status.panelUrl) {
      linkWrap.hidden = false;
      link.href = status.panelUrl;
      link.title = status.panelUrl;
    } else {
      linkWrap.hidden = true;
    }

    var logsEl = $('logs');
    var logsText = status.logs || '';
    if (logsText !== state.lastLogs) {
      state.lastLogs = logsText;
      logsEl.textContent = logsText || '暂无日志';
      $('logs-count').textContent = logsText ? String(logsText.split('\n').length) : '0';
      logsEl.scrollTop = logsEl.scrollHeight;
    }

    if (isOps()) {
      if (running) {
        var opsDetail = status.state || '运行中';
        if (status.client && status.client.pid) opsDetail += ' · client pid ' + status.client.pid;
        if (status.remote && status.remote.host) opsDetail += ' · ' + status.remote.host + ':' + (status.remote.remoteDir || '');
        setText('ribbon-main', opsDetail);
      } else if (status.remoteState === 'ERROR') {
        setText('ribbon-main', '上次部署/启动失败 — 查看日志或修正配置后重试');
      } else {
        setText('ribbon-main', '未运行 — 填写配置和 SSH 后点击“一键部署并启动”');
      }
    } else if (running) {
      var detail = roleName() + '运行中';
      if (status.pid != null) detail += ' · pid ' + status.pid;
      var stateName = status.state || status.clientState || status.serverState;
      if (stateName) detail += ' · ' + stateName;
      if (status.panelUrl) detail += ' · 观测面板 ' + status.panelUrl;
      setText('ribbon-main', detail);
    } else if (status.exitCode != null) {
      setText('ribbon-main', roleName() + '已停止（退出码 ' + status.exitCode + '）');
    } else {
      setText('ribbon-main', roleName() + '未启动 — 填写配置后点击“一键启动' + roleName() + '”');
    }
    setText('ribbon-meta', status.configPath || status.workDir || '');
    tickClock();
  }

  function tickClock() {
    var status = state.status || {};
    var detail = status.running ? (status.state || (status.pid != null ? 'PID ' + status.pid : 'RUNNING')) : 'IDLE';
    setText('footer-right', weekdayClock() + ' · ' + detail);
  }

  /* ---------------- boot ---------------- */

  function bindEvents() {
    $('save-btn').addEventListener('click', function () { submit('/api/save'); });
    $('start-btn').addEventListener('click', function () { submit('/api/start'); });
    $('stop-btn').addEventListener('click', stopClient);
    $('config-form').addEventListener('submit', function (event) { event.preventDefault(); });
    var clearOne = function (event) {
      var wrapper = event.target.closest ? event.target.closest('.field') : null;
      if (!wrapper) return;
      wrapper.classList.remove('invalid');
      var node = wrapper.querySelector('.field-error');
      if (node) {
        node.hidden = true;
        node.textContent = '';
      }
    };
    $('config-form').addEventListener('input', clearOne);
    $('config-form').addEventListener('change', clearOne);
  }

  function boot() {
    setMode('boot');
    setText('ribbon-main', '正在加载配置表单…');
    tickClock();
    bindEvents();

    Promise.all([api('/api/schema'), api('/api/config')]).then(function (results) {
      var schemaResult = results[0];
      var configResult = results[1];
      if (schemaResult.status === 401 || configResult.status === 401) {
        setLocked();
        return;
      }
      if (!schemaResult.ok || !configResult.ok || !schemaResult.data.groups) {
        setMode('error');
        setText('ribbon-main', '加载配置表单失败：HTTP ' + (schemaResult.status || configResult.status));
        showToast('无法加载配置表单元数据', 'error');
        return;
      }
      buildForm(schemaResult.data, configResult.data);
      refreshStatus();
      setInterval(refreshStatus, 1500);
      setInterval(tickClock, 1000);
    }).catch(function () {
      setMode('error');
      setText('ribbon-main', '无法连接启动面板 API');
      showToast('无法连接启动面板 API', 'error');
    });

    document.addEventListener('visibilitychange', function () {
      if (!document.hidden) refreshStatus();
    });
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();
