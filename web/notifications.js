// Small, dependency-free wrapper around browser notifications. Keeping this
// separate from DOM rendering makes the permission and delivery path testable.

export function notificationsSupported(env = globalThis) {
  return 'Notification' in env;
}

export async function requestAlertPermission(env = globalThis) {
  if (!notificationsSupported(env)) return 'unsupported';
  return env.Notification.requestPermission();
}

export async function showAlertNotification(event, env = globalThis) {
  if (!notificationsSupported(env) || env.Notification.permission !== 'granted') {
    return false;
  }

  const labels = [...event.tickers, ...event.topics].join(' · ');
  const options = {
    body: labels ? `${event.source} · ${labels}` : event.source,
    icon: './icons/icon-192.png',
    badge: './icons/icon-192.png',
    tag: `vestitor-${event.id}`,
    renotify: true,
    data: { url: event.canonical_url },
  };

  if ('serviceWorker' in env.navigator) {
    const registration = await env.navigator.serviceWorker.ready;
    await registration.showNotification(event.title, options);
  } else {
    new env.Notification(event.title, options);
  }
  return true;
}
