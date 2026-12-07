import OSEnum, { BrowserEnum } from '@interfaces/OSType';
import { osName } from './osName';

export function getOS() {
  if (typeof window === 'undefined') {
    return OSEnum.MAC;
  }
  //@ts-ignore
  // We fall back to checking the User-Agent string if a browser does not support the properties below.
  const platform = window?.navigator?.userAgentData?.platform || window?.navigator?.platform;

  return osName(platform, window?.navigator?.userAgent) as OSEnum;
}

export function isMac() {
  return getOS() === OSEnum.MAC;
}

// This may not be a completely reliable way to detect what browser the user is using,
// but it can give a general idea of the proportion of browser types used.
export function getBrowser() {
  let browser: BrowserEnum = BrowserEnum.UNKNOWN;
  if (typeof window === 'undefined') {
    return browser;
  }

  const userAgent = window?.navigator?.userAgent;
  if (userAgent) {
    if (userAgent.includes('Opera') || userAgent.includes('Opr')) {
      browser = BrowserEnum.OPERA;
    } else if (userAgent.includes('Edg')) {
      browser = BrowserEnum.EDGE;
    } else if (userAgent.includes('Chrome')) {
      browser = BrowserEnum.CHROME;
    } else if (userAgent.includes('Safari')) {
      browser = BrowserEnum.SAFARI;
    } else if (userAgent.includes('Firefox')) {
      browser = BrowserEnum.FIREFOX;
    }
  }

  return browser;
}

export default OSEnum;
