import fc from "fast-check";

/**
 * Any Unicode scalar value except U+0000 and surrogates, so generated strings
 * are valid text with no NUL. Tests add NUL characters explicitly when needed.
 */
const scalarValue = fc
  .integer({ min: 1, max: 0x10ffff })
  .filter((codePoint) => codePoint < 0xd800 || codePoint > 0xdfff);

/**
 * Generates valid NUL-free Unicode text whose length is counted in code
 * points, the same unit the queue validates against.
 */
export function unicodeText(constraints: { minLength?: number; maxLength: number }): fc.Arbitrary<string> {
  return fc
    .array(scalarValue, constraints)
    .map((codePoints) => String.fromCodePoint(...codePoints));
}
