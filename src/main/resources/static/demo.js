// A minimal STOMP 1.2 client over a plain WebSocket: CONNECT with the token, SUBSCRIBE to the
// user's own queue, and show every MESSAGE frame. No library, so the page has no outside requests.
(function () {
  const statusEl = document.getElementById('status');
  const alertsEl = document.getElementById('alerts');
  let socket;

  function frame(command, headers, body) {
    let text = command + '\n';
    for (const [name, value] of Object.entries(headers)) {
      text += name + ':' + value + '\n';
    }
    return text + '\n' + (body || '') + '\0';
  }

  function parse(data) {
    const [head, ...rest] = data.split('\n\n');
    const lines = head.split('\n');
    return { command: lines[0], body: rest.join('\n\n').replace(/\0$/, '') };
  }

  function show(message) {
    const item = document.createElement('li');
    const title = document.createElement('strong');
    title.textContent = message.title;
    const body = document.createElement('span');
    body.textContent = message.body;
    const meta = document.createElement('small');
    meta.textContent = ' ' + message.type + ' at ' + new Date(message.occurredAt).toLocaleTimeString();
    item.append(title, body, meta);
    alertsEl.prepend(item);
  }

  document.getElementById('connect').addEventListener('click', function () {
    if (socket) {
      socket.close();
    }
    const token = document.getElementById('token').value.trim();
    const scheme = location.protocol === 'https:' ? 'wss://' : 'ws://';
    socket = new WebSocket(scheme + location.host + '/ws');
    statusEl.textContent = 'Connecting...';
    socket.onopen = function () {
      socket.send(frame('CONNECT', { 'accept-version': '1.2', host: location.host, Authorization: 'Bearer ' + token }));
    };
    socket.onmessage = function (event) {
      if (event.data === '\n') {
        return; // heart-beat
      }
      const received = parse(event.data);
      if (received.command === 'CONNECTED') {
        statusEl.textContent = 'Connected, waiting for alerts';
        socket.send(frame('SUBSCRIBE', { id: 'alerts', destination: '/user/queue/notifications' }));
      } else if (received.command === 'MESSAGE') {
        show(JSON.parse(received.body));
      } else if (received.command === 'ERROR') {
        statusEl.textContent = 'Refused: check the token (they last 5 minutes)';
      }
    };
    socket.onclose = function () {
      if (!statusEl.textContent.startsWith('Refused')) {
        statusEl.textContent = 'Disconnected';
      }
    };
  });
})();
