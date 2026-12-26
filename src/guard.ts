const email = /[a-z0-9.!#$%&'*+\/=?^_`{|}~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+/i;
const compactPhone = /^(?:0[1-9]\d{8}|0[5789]0\d{8}|0800\d{7})$/;
const hyphenatedPhone = /^(?:0[5789]0-\d{4}-\d{4}|0800-\d{3}-\d{4}|0120-\d{3}-\d{3}|0[1-9](?:-\d{4}|\d-\d{3}|\d{2}-\d{2})-\d{4})$/;
const postalCode = /(?<!\d)〒?\d{3}-\d{4}(?!\d)/g;
const addressIndicator = /住所|東京都|北海道|(?:京都|大阪)府|[\p{Script=Han}々ヶ]{2,3}県|[\p{Script=Han}々ヶ]{1,8}[市区町村郡]|丁目|番地/u;
const bankIndicator = /銀行口座|口座番号|口座|支店番号|暗証番号|\bPIN\b|パスコード|パスワード|\bbank[ \t_-]+account\b|\baccount[ \t_-]+number\b|\bpass(?:code|word)\b/gi;
const secretToken = /(?:\b(?:sk-|ghp_|gho_|mgst_)[a-z0-9_-]+|\bAKIA[0-9A-Z]{16}\b|\bBearer[ \t]+[a-z0-9._~+\/=-]+|-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----)/i;

function passesLuhn(digits: string): boolean {
  let sum = 0;
  for (let i = digits.length - 1; i >= 0; i--) {
    let digit = Number(digits[i]);
    if ((digits.length - i) % 2 === 0) digit *= 2;
    sum += digit > 9 ? digit - 9 : digit;
  }
  return sum % 10 === 0;
}

export function sensitiveCategory(text: string, blockedKeywords = "") {
  const normalized = text.normalize("NFKC");
  if (email.test(normalized)) return "email";
  if (secretToken.test(normalized)) return "secret_token";

  for (const match of normalized.matchAll(postalCode)) {
    const nearby = normalized.slice(Math.max(0, match.index - 40), match.index + match[0].length + 40);
    if (addressIndicator.test(nearby)) return "address_jp";
  }
  for (const match of normalized.matchAll(bankIndicator)) {
    const nearby = normalized.slice(Math.max(0, match.index - 24), match.index + match[0].length + 24);
    if (/\d{4,}/.test(nearby)) return "bank_or_pin";
  }

  // Compare complete digit sequences so longer identifiers do not match by substring.
  for (const [sequence] of normalized.matchAll(/\d+(?:[ \t-]+\d+)*/g)) {
    if (compactPhone.test(sequence) || hyphenatedPhone.test(sequence)) return "phone_jp";
    const digits = sequence.replace(/[ \t-]/g, "");
    if (digits.length >= 13 && digits.length <= 19 && passesLuhn(digits)) return "credit_card";
  }

  const lower = normalized.toLowerCase();
  const keywords = blockedKeywords.split(",").map(keyword => keyword.trim().normalize("NFKC").toLowerCase());
  if (keywords.some(keyword => keyword && lower.includes(keyword))) return "blocked_keyword";
}
