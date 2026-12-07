/*
 * The operating system from the browser's platform and user agent. Linux browsers report
 * platforms like "Linux x86_64", which matched no list, so getOS called them macOS and the
 * app showed and expected Mac shortcuts there. No imports: Node runs it in tests/unit.
 * The names are OSEnum's values.
 */

const MAC_PLATFORMS = ['macOS', 'Macintosh', 'MacIntel', 'MacPPC', 'Mac68K'];
const WINDOWS_PLATFORMS = ['Win32', 'Win64', 'Windows', 'WinCE'];
const IOS_PLATFORMS = ['iPhone', 'iPad', 'iPod'];

function fromPlatform(platform: string, userAgent: string): string | null {
  if (MAC_PLATFORMS.includes(platform)) {
    return 'macOS';
  }
  if (WINDOWS_PLATFORMS.includes(platform)) {
    return 'Windows';
  }
  if (IOS_PLATFORMS.includes(platform)) {
    return 'iOS';
  }
  if (platform === 'Chrome OS' || platform === 'ChromeOS') {
    return 'ChromeOS';
  }
  if (platform === 'Android') {
    return 'Android';
  }
  if (platform.startsWith('Linux')) {
    // Android and ChromeOS browsers also report a Linux platform.
    if (userAgent.includes('Android')) {
      return 'Android';
    }
    if (userAgent.includes('CrOS')) {
      return 'ChromeOS';
    }
    return 'Linux';
  }
  return null;
}

function fromUserAgent(userAgent: string): string | null {
  if (/(iPhone|iPad)/.test(userAgent)) {
    return 'iOS';
  }
  if (userAgent.includes('Macintosh')) {
    return 'macOS';
  }
  if (userAgent.includes('Windows')) {
    return 'Windows';
  }
  if (userAgent.includes('Android')) {
    return 'Android';
  }
  if (userAgent.includes('CrOS')) {
    return 'ChromeOS';
  }
  if (userAgent.includes('Linux')) {
    return 'Linux';
  }
  return null;
}

export function osName(platform?: string | null, userAgent?: string | null): string {
  const agent = userAgent || '';
  return (platform && fromPlatform(platform, agent)) || fromUserAgent(agent) || 'macOS';
}
