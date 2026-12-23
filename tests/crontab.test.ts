// This code was based on code from node-cron 4.6.0:
//   https://github.com/node-cron/node-cron
/*
ISC License
Copyright (c) 2016, Lucas Merencia <lucas.merencia@gmail.com>

Permission to use, copy, modify, and/or distribute this software for any
 purpose with or without fee is hereby granted, provided that the above
 copyright notice and this permission notice appear in all copies.

THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
*/

import { validateCrontab as validate, convertExpression, TimeMatcher } from '../src/scheduler/crontab';

const conversion = (expression: string) =>
  convertExpression(expression)
    .map((field) => field.join(','))
    .join(' ');

//////////////////
// Conversion tests
//////////////////
describe('asterisk-to-range-conversion', () => {
  it('should convert * to ranges', () => {
    const expressions = '* * * * * *';
    const expression = conversion(expressions);
    expect(expression).toBe(
      '0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 1,2,3,4,5,6,7,8,9,10,11,12 0,1,2,3,4,5,6',
    );
  });

  it('should convert * to ranges', () => {
    const expressions = '* * * * *';
    const expression = conversion(expressions);
    expect(expression).toBe(
      '0 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 1,2,3,4,5,6,7,8,9,10,11,12 0,1,2,3,4,5,6',
    );
  });
});

describe('names-conversion', () => {
  it('should convert month names', () => {
    const expression = conversion('* * * * January,February *');
    const expressions = expression.split(' ');
    expect(expressions[4]).toBe('1,2');
  });

  it('should convert week day names', () => {
    const expression = conversion('* * * * * Mon,Sun');
    const expressions = expression.split(' ');
    expect(expressions[5]).toBe('1,0');
  });
});

describe('month-names-conversion', () => {
  it('should convert month names', () => {
    const months = conversion(
      '* * * * January,February,March,April,May,June,July,August,September,October,November,December',
    ).split(' ')[4];
    expect(months).toBe('1,2,3,4,5,6,7,8,9,10,11,12');
  });

  it('should convert month names', () => {
    const months = conversion('* * * * Jan,Feb,Mar,Apr,May,Jun,Jul,Aug,Sep,Oct,Nov,Dec').split(' ')[4];
    expect(months).toBe('1,2,3,4,5,6,7,8,9,10,11,12');
  });
});

describe('range-conversion', () => {
  it('should convert ranges to numbers', () => {
    const expressions = '0-3 0-3 0-2 1-3 1-2 0-3';
    const expression = conversion(expressions);
    expect(expression).toBe('0,1,2,3 0,1,2,3 0,1,2 1,2,3 1,2 0,1,2,3');
  });

  it('should convert ranges to numbers', () => {
    const expressions = '0-3 0-3 8-10 1-3 1-2 0-3';
    const expression = conversion(expressions);
    expect(expression).toBe('0,1,2,3 0,1,2,3 8,9,10 1,2,3 1,2 0,1,2,3');
  });

  it('should convert comma delimited ranges to numbers', () => {
    const expressions = '0-2,10-23 * * * * *';
    const expression = conversion(expressions).split(' ')[0];
    expect(expression).toBe('0,1,2,10,11,12,13,14,15,16,17,18,19,20,21,22,23');
  });
});

describe('step-values-conversion', () => {
  it('should convert step values', () => {
    const expressions = conversion('1-10/2 0-9/5 */3 */10 */4 *').split(' ');
    expect(expressions[0]).toBe('1,3,5,7,9');
    expect(expressions[1]).toBe('0,5');
    expect(expressions[2]).toBe('0,3,6,9,12,15,18,21');
    expect(expressions[3]).toBe('1,11,21,31');
    expect(expressions[4]).toBe('1,5,9');
  });

  it('should reject a step on a list or a non-numeric step', () => {
    expect(() => validate('1,2,3/2 * * * *')).toThrow('1,2,3/2 is a invalid expression for minute');
    expect(() => validate('*/someString * * * *')).toThrow('*/someString is a invalid expression for minute');
  });
});

describe('inverted-range-conversion', () => {
  it('should wrap inverted ranges through the field bounds', () => {
    expect(conversion('0 22-2 * * *').split(' ')[2]).toBe('22,23,0,1,2');
    expect(conversion('0 0 * * Fri-Mon').split(' ')[5]).toBe('5,6,0,1');
  });
});

describe('week-day-names-conversion', () => {
  it('should convert week day names names', () => {
    const weekDays = conversion('* * * * Monday,Tuesday,Wednesday,Thursday,Friday,Saturday,Sunday').split(' ')[5];
    expect(weekDays).toBe('1,2,3,4,5,6,0');
  });

  it('should convert short week day names names', () => {
    const weekDays = conversion('* * * * Mon,Tue,Wed,Thu,Fri,Sat,Sun').split(' ')[5];
    expect(weekDays).toBe('1,2,3,4,5,6,0');
  });

  it('should convert 7 to 0', () => {
    const weekDays = conversion('* * * * 7').split(' ')[5];
    expect(weekDays).toBe('0');
  });

  // Regression: day-of-week 7 (Sunday) must fold to 0 only after ranges expand, so ranges ending in 7 survive.
  it('should expand day-of-week ranges that include 7 (Sunday) correctly', () => {
    expect(conversion('* * * * 5-7').split(' ')[5]).toBe('5,6,0'); // Fri,Sat,Sun
    expect(conversion('* * * * 6-7').split(' ')[5]).toBe('6,0'); // Sat,Sun
    expect(conversion('* * * * 1-7').split(' ')[5]).toBe('1,2,3,4,5,6,0'); // every day
    expect(conversion('* * * * 0-7').split(' ')[5]).toBe('0,1,2,3,4,5,6'); // every day, deduped
    expect(conversion('* * * * 1,7').split(' ')[5]).toBe('1,0'); // Mon,Sun
  });
});

/////////////
// Validation tests
/////////////

describe('pattern-validation', () => {
  describe('validate day of month', () => {
    it('should fail with invalid day of month', () => {
      expect(() => {
        validate('* * 32 * *');
      }).toThrow('32 is a invalid expression for day of month');
    });

    it('should not fail with valid day of month', () => {
      expect(() => {
        validate('0 * * 15 * *');
      }).not.toThrow();
    });

    it('should not fail with * for day of month', () => {
      expect(() => {
        validate('* * * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2 for day of month', () => {
      expect(() => {
        validate('* * */2 * *');
      }).not.toThrow();
    });
  });
});

describe('pattern-validation', () => {
  describe('validate hour', () => {
    it('should fail with invalid hour', () => {
      expect(() => {
        validate('* 25 * * *');
      }).toThrow('25 is a invalid expression for hour');
    });

    it('should not fail with valid hour', () => {
      expect(() => {
        validate('* 12 * * *');
      }).not.toThrow();
    });

    it('should not fail with * for hour', () => {
      expect(() => {
        validate('* * * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2 for hour', () => {
      expect(() => {
        validate('* */2 * * *');
      }).not.toThrow();
    });

    it('should accept range for hours', () => {
      expect(() => {
        validate('* 3-20 * * *');
      }).not.toThrow();
    });
  });
});

describe('pattern-validation', () => {
  describe('validate minutes', () => {
    it('should fail with invalid minute', () => {
      expect(() => {
        validate('63 * * * *');
      }).toThrow('63 is a invalid expression for minute');
    });

    it('should not fail with valid minute', () => {
      expect(() => {
        validate('30 * * * *');
      }).not.toThrow();
    });

    it('should not fail with *', () => {
      expect(() => {
        validate('* * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2', () => {
      expect(() => {
        validate('*/2 * * * *');
      }).not.toThrow();
    });
  });
});

describe('pattern-validation', () => {
  describe('validate month', () => {
    it('should fail with invalid month', () => {
      expect(() => {
        validate('* * * 13 *');
      }).toThrow('13 is a invalid expression for month');
    });

    it('should fail with invalid month name', () => {
      expect(() => {
        validate('* * * foo *');
      }).toThrow('foo is a invalid expression for month');
    });

    it('should not fail with valid month', () => {
      expect(() => {
        validate('* * * 10 *');
      }).not.toThrow();
    });

    it('should not fail with valid month name', () => {
      expect(() => {
        validate('* * * September *');
      }).not.toThrow();
    });

    it('should not fail with * for month', () => {
      expect(() => {
        validate('* * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2 for month', () => {
      expect(() => {
        validate('* * * */2 *');
      }).not.toThrow();
    });
  });
});

describe('pattern-validation', () => {
  describe('validate seconds', () => {
    it('should fail with invalid second', () => {
      expect(() => {
        validate('63 * * * * *');
      }).toThrow('63 is a invalid expression for second');
    });

    it('should not fail with valid second', () => {
      expect(() => {
        validate('30 * * * * *');
      }).not.toThrow();
    });

    it('should not fail with * for second', () => {
      expect(() => {
        validate('* * * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2 for second', () => {
      expect(() => {
        validate('*/2 * * * * *');
      }).not.toThrow();
    });
  });
});

describe('pattern-validation', () => {
  it('should succeed with a valid expression', () => {
    expect(() => {
      validate('59 * * * *');
    }).not.toThrow();
  });

  it('should fail with an invalid expression', () => {
    expect(() => {
      validate('60 * * * *');
    }).toThrow('60 is a invalid expression for minute');
  });

  it('should fail without a string', () => {
    expect(() => {
      validate(50 as unknown as string);
    }).toThrow('pattern must be a string!');
  });
});

describe('pattern-validation', () => {
  describe('validate week day', () => {
    it('should fail with invalid week day', () => {
      expect(() => {
        validate('* * * * 9');
      }).toThrow('9 is a invalid expression for week day');
    });

    it('should fail with invalid week day name', () => {
      expect(() => {
        validate('* * * * foo');
      }).toThrow('foo is a invalid expression for week day');
    });

    it('should not fail with valid week day', () => {
      expect(() => {
        validate('* * * * 5');
      }).not.toThrow();
    });

    it('should not fail with valid week day name', () => {
      expect(() => {
        validate('* * * * Friday');
      }).not.toThrow();
    });

    it('should not fail with * for week day', () => {
      expect(() => {
        validate('* * * * *');
      }).not.toThrow();
    });

    it('should not fail with */2 for week day', () => {
      expect(() => {
        validate('* * * */2 *');
      }).not.toThrow();
    });

    it('should not fail with Monday-Sunday for week day', () => {
      expect(() => {
        validate('* * * * Monday-Sunday');
      }).not.toThrow();
    });

    it('should not fail with 1-7 for week day', () => {
      expect(() => {
        validate('0 0 1 1 1-7');
      }).not.toThrow();
    });
  });
});

/////////
// Time matcher
/////////

describe('TimeMatcher', () => {
  describe('wildcard', () => {
    const tests = [
      {
        name: 'wildcard for second',
        pattern: '* * * * * *',
        date: new Date(new Date().setMilliseconds(0)),
        expected: true,
      },
      { name: 'wildcard for minute', pattern: '0 * * * * *', date: new Date(2018, 0, 1, 10, 20, 0), expected: true },
      { name: 'wildcard for minute', pattern: '0 * * * * *', date: new Date(2018, 0, 1, 10, 20, 1), expected: false },
      { name: 'wildcard for hour', pattern: '0 0 * * * *', date: new Date(2018, 0, 1, 10, 0, 0), expected: true },
      { name: 'wildcard for hour', pattern: '0 0 * * * *', date: new Date(2018, 0, 1, 10, 1, 0), expected: false },
      { name: 'wildcard for day', pattern: '0 0 0 * * *', date: new Date(2018, 0, 1, 0, 0, 0), expected: true },
      { name: 'wildcard for day', pattern: '0 0 0 * * *', date: new Date(2018, 0, 1, 1, 0, 0), expected: false },
      { name: 'wildcard for month', pattern: '0 0 0 1 * *', date: new Date(2018, 0, 1, 0, 0, 0), expected: true },
      { name: 'wildcard for month', pattern: '0 0 0 1 * *', date: new Date(2018, 0, 2, 0, 0, 0), expected: false },
      { name: 'wildcard for weekday', pattern: '0 0 0 1 4 *', date: new Date(2018, 3, 1, 0, 0, 0), expected: true },
      { name: 'wildcard for weekday', pattern: '0 0 0 1 4 *', date: new Date(2018, 3, 2, 0, 0, 0), expected: false },
    ];

    test.each(tests)('should accept $name Date ($expected)', ({ pattern, date, expected }) => {
      const matcher = new TimeMatcher(pattern);
      expect(matcher.match(date)).toBe(expected);
    });

    test.each(tests)('should accept $name time ($expected)', ({ pattern, date, expected }) => {
      const time = date.getTime();
      const matcher = new TimeMatcher(pattern);
      expect(matcher.match(time)).toBe(expected);
    });
  });

  describe('single value', () => {
    const tests = [
      { name: 'second', pattern: '5 * * * * *', date: new Date(2018, 0, 1, 0, 0, 5), expected: true },
      { name: 'second', pattern: '5 * * * * *', date: new Date(2018, 0, 1, 0, 0, 6), expected: false },
      { name: 'minute', pattern: '0 5 * * * *', date: new Date(2018, 0, 1, 0, 5, 0), expected: true },
      { name: 'minute', pattern: '0 5 * * * *', date: new Date(2018, 0, 1, 0, 6, 0), expected: false },
      { name: 'hour', pattern: '0 0 5 * * *', date: new Date(2018, 0, 1, 5, 0, 0), expected: true },
      { name: 'hour', pattern: '0 0 5 * * *', date: new Date(2018, 0, 1, 6, 0, 0), expected: false },
      { name: 'day', pattern: '0 0 0 5 * *', date: new Date(2018, 0, 5, 0, 0, 0), expected: true },
      { name: 'day', pattern: '0 0 0 5 * *', date: new Date(2018, 0, 6, 0, 0, 0), expected: false },
      { name: 'month', pattern: '0 0 0 1 5 *', date: new Date(2018, 4, 1, 0, 0, 0), expected: true },
      { name: 'month', pattern: '0 0 0 1 5 *', date: new Date(2018, 5, 1, 0, 0, 0), expected: false },
      { name: 'weekday', pattern: '0 0 0 * * monday', date: new Date(2018, 4, 7, 0, 0, 0), expected: true },
      { name: 'weekday', pattern: '0 0 0 * * monday', date: new Date(2018, 4, 8, 0, 0, 0), expected: false },
    ];

    test.each(tests)('should accept single value for $name ($expected)', ({ pattern, date, expected }) => {
      const matcher = new TimeMatcher(pattern);
      expect(matcher.match(date)).toBe(expected);
    });

    test.each(tests)('should accept single value for $name time ($expected)', ({ pattern, date, expected }) => {
      const time = date.getTime();
      const matcher = new TimeMatcher(pattern);
      expect(matcher.match(time)).toBe(expected);
    });
  });

  describe('multiple values', () => {
    const tests = [
      {
        name: 'second',
        pattern: '5,6 * * * * *',
        dates: [
          { date: new Date(2018, 0, 1, 0, 0, 5), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 6), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 7), expected: false },
        ],
      },
      {
        name: 'minute',
        pattern: '0 5,6 * * * *',
        dates: [
          { date: new Date(2018, 0, 1, 0, 5, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 6, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 7, 0), expected: false },
        ],
      },
      {
        name: 'hour',
        pattern: '0 0 5,6 * * *',
        dates: [
          { date: new Date(2018, 0, 1, 5, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 6, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 7, 0, 0), expected: false },
        ],
      },
      {
        name: 'day',
        pattern: '0 0 0 5,6 * *',
        dates: [
          { date: new Date(2018, 0, 5, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 6, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 7, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'month',
        pattern: '0 0 0 1 may,june *',
        dates: [
          { date: new Date(2018, 4, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 5, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 6, 1, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'week day',
        pattern: '0 0 0 * * monday,tue',
        dates: [
          { date: new Date(2018, 4, 7, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 8, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 9, 0, 0, 0), expected: false },
        ],
      },
    ];

    test.each(tests)('should accept multiple date values for $name', ({ pattern, dates }) => {
      const matcher = new TimeMatcher(pattern);
      dates.forEach(({ date, expected }) => {
        expect(matcher.match(date)).toBe(expected);
      });
    });

    test.each(tests)('should accept multiple time values for $name', ({ pattern, dates }) => {
      const matcher = new TimeMatcher(pattern);
      dates.forEach(({ date, expected }) => {
        const time = date.getTime();
        expect(matcher.match(time)).toBe(expected);
      });
    });
  });

  describe('range', () => {
    const tests = [
      {
        name: 'second',
        pattern: '5-7 * * * * *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 0, 5), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 6), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 7), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 8), expected: false },
        ],
      },
      {
        name: 'minute',
        pattern: '0 5-7 * * * *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 5, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 6, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 7, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 8, 0), expected: false },
        ],
      },
      {
        name: 'hour',
        pattern: '0 0 5-7 * * *',
        cases: [
          { date: new Date(2018, 0, 1, 5, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 6, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 7, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 8, 0, 0), expected: false },
        ],
      },
      {
        name: 'day',
        pattern: '0 0 0 5-7 * *',
        cases: [
          { date: new Date(2018, 0, 5, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 6, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 7, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 8, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'month',
        pattern: '0 0 0 1 may-july *',
        cases: [
          { date: new Date(2018, 4, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 5, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 6, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 7, 1, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'week day',
        pattern: '0 0 0 * * monday-wed',
        cases: [
          { date: new Date(2018, 4, 7, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 8, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 9, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 10, 0, 0, 0), expected: false },
        ],
      },
    ];

    test.each(tests)('should accept range for $name', ({ pattern, cases }) => {
      const matcher = new TimeMatcher(pattern);
      cases.forEach(({ date, expected }) => {
        expect(matcher.match(date)).toBe(expected);
      });
    });

    test.each(tests)('should accept range for $name', ({ pattern, cases }) => {
      const matcher = new TimeMatcher(pattern);
      cases.forEach(({ date, expected }) => {
        const time = date.getTime();
        expect(matcher.match(time)).toBe(expected);
      });
    });
  });

  describe('step values', () => {
    const tests = [
      {
        name: 'second',
        pattern: '*/2 * * * * *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 0, 2), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 6), expected: true },
          { date: new Date(2018, 0, 1, 0, 0, 7), expected: false },
        ],
      },
      {
        name: 'minute',
        pattern: '0 */2 * * * *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 2, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 6, 0), expected: true },
          { date: new Date(2018, 0, 1, 0, 7, 0), expected: false },
        ],
      },
      {
        name: 'hour',
        pattern: '0 0 */2 * * *',
        cases: [
          { date: new Date(2018, 0, 1, 2, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 6, 0, 0), expected: true },
          { date: new Date(2018, 0, 1, 7, 0, 0), expected: false },
        ],
      },
      {
        name: 'day',
        pattern: '0 0 0 */2 * *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 5, 0, 0, 0), expected: true },
          { date: new Date(2018, 0, 6, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'month',
        pattern: '0 0 0 1 */2 *',
        cases: [
          { date: new Date(2018, 0, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 1, 0, 0, 0), expected: true },
          { date: new Date(2018, 5, 1, 0, 0, 0), expected: false },
        ],
      },
      {
        name: 'week day',
        pattern: '0 0 0 * * */2',
        cases: [
          { date: new Date(2018, 4, 6, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 8, 0, 0, 0), expected: true },
          { date: new Date(2018, 4, 9, 0, 0, 0), expected: false },
        ],
      },
    ];

    test.each(tests)('should accept step values for $name', ({ pattern, cases }) => {
      const matcher = new TimeMatcher(pattern);
      cases.forEach(({ date, expected }) => {
        expect(matcher.match(date)).toBe(expected);
      });
    });

    test.each(tests)('should accept step values for $name time', ({ pattern, cases }) => {
      const matcher = new TimeMatcher(pattern);
      cases.forEach(({ date, expected }) => {
        const time = date.getTime();
        expect(matcher.match(time)).toBe(expected);
      });
    });
  });

  describe('timezone', () => {
    const tests = [
      {
        name: 'America/Sao_Paulo',
        pattern: '0 0 0 * * *',
        timezone: 'America/Sao_Paulo',
        date: new Date('Thu Oct 11 2018 03:00:00Z'),
        expected: true,
      },
      {
        name: 'Europe/Rome',
        pattern: '0 0 0 * * *',
        timezone: 'Europe/Rome',
        date: new Date('Thu Oct 11 2018 22:00:00Z'),
        expected: true,
      },
    ];

    test.each(tests)('should match with timezone $name', ({ pattern, timezone, date, expected }) => {
      const matcher = new TimeMatcher(pattern, timezone);
      expect(matcher.match(date)).toBe(expected);
    });

    test.each(tests)('should match with timezone $name time', ({ pattern, timezone, date, expected }) => {
      const matcher = new TimeMatcher(pattern, timezone);
      const time = date.getTime();
      expect(matcher.match(time)).toBe(expected);
    });

    /*
        it('should match with all available timezone of moment-timezone', () => {
            const allTimeZone = moment.tz.names();
            for (const zone in allTimeZone) {
                const tmp = moment();
                const expected = moment.tz(tmp,allTimeZone[zone]);
                const pattern = expected.second() + ' ' + expected.minute() + ' ' + expected.hour() + ' ' + expected.date() + ' ' + (expected.month()+1) + ' ' + expected.day();
                const matcher = new TimeMatcher(pattern, allTimeZone[zone]);
                const utcTime = new Date(tmp.year(), tmp.month(), tmp.date(), tmp.hour(), tmp.minute(), tmp.second(), tmp.millisecond());
                expect(matcher.match(utcTime));
            }
        });
        */
  });
});

describe('extended syntax', () => {
  const at = (iso: string) => new Date(iso);

  it('should accept nicknames and ? in day fields', () => {
    expect(conversion('@daily')).toBe(conversion('0 0 * * *'));
    expect(conversion('0 0 ? * 1')).toBe(conversion('0 0 * * 1'));
  });

  it('should match L, L-n, nW, nL and n#m tokens', () => {
    expect(new TimeMatcher('0 0 L * *', 'UTC').match(at('2024-02-29T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 L * *', 'UTC').match(at('2025-02-28T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 L-1 * *', 'UTC').match(at('2025-04-29T00:00:00Z'))).toBe(true);
    // Nov 15 2025 is a Saturday, so 15W is Friday the 14th
    expect(new TimeMatcher('0 0 15W * *', 'UTC').match(at('2025-11-14T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 * * 5L', 'UTC').match(at('2025-10-31T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 * * 5L', 'UTC').match(at('2025-10-24T00:00:00Z'))).toBe(false);
    expect(new TimeMatcher('0 0 * * 2#3', 'UTC').match(at('2025-10-21T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 * * 2#3', 'UTC').match(at('2025-10-14T00:00:00Z'))).toBe(false);
  });

  // Standard cron, croniter (Python SDK) and robfig/cron (Go SDK) all run a day that matches either day field
  it('should run on either day field when both are restricted', () => {
    const matcher = new TimeMatcher('0 0 1,15 * 5', 'UTC');
    // Fri Jan 8 2027 matches only the day of week, Mon Feb 1 2027 only the day of month
    expect(matcher.match(at('2027-01-08T00:00:00Z'))).toBe(true);
    expect(matcher.match(at('2027-02-01T00:00:00Z'))).toBe(true);
    expect(matcher.match(at('2027-01-07T00:00:00Z'))).toBe(false);
    const fires: string[] = [];
    for (let t = at('2026-12-31T23:59:59Z'); fires.length < 6; ) {
      t = matcher.nextWakeupTime(t);
      fires.push(t.toISOString().slice(0, 10));
    }
    expect(fires).toEqual(['2027-01-01', '2027-01-08', '2027-01-15', '2027-01-22', '2027-01-29', '2027-02-01']);
  });

  it('should need both day fields when either is * or ?', () => {
    expect(new TimeMatcher('0 0 13 * *', 'UTC').match(at('2027-01-08T00:00:00Z'))).toBe(false);
    expect(new TimeMatcher('0 0 * * 5', 'UTC').match(at('2027-02-01T00:00:00Z'))).toBe(false);
    expect(new TimeMatcher('0 0 ? * 5', 'UTC').match(at('2027-01-08T00:00:00Z'))).toBe(true);
    expect(new TimeMatcher('0 0 13 * ?', 'UTC').match(at('2027-01-08T00:00:00Z'))).toBe(false);
  });

  it('should accept an impossible day of month when the day of week can still fire', () => {
    // Every Monday in February, plus a 30th that never comes
    const matcher = new TimeMatcher('0 0 30 2 1', 'UTC');
    expect(matcher.nextWakeupTime(at('2027-01-01T00:00:00Z')).toISOString()).toBe('2027-02-01T00:00:00.000Z');
  });

  it('should reject impossible dates and extra fields', () => {
    expect(() => validate('0 0 31 2 *')).toThrow('impossible day of month');
    expect(() => validate('* * * * * * *')).toThrow('expected 5 or 6 fields but got 7');
    expect(() => validate('0 0 1-15W * *')).toThrow('is a invalid expression for day of month');
  });
});

describe('nextWakeupTime', () => {
  const HOUR = 3600_000;

  // Every matching second in (start, end), found by checking each second
  function scan(matcher: TimeMatcher, start: number, end: number) {
    const times: number[] = [];
    for (let t = start + 1000; t < end; t += 1000) if (matcher.match(t)) times.push(t);
    return times;
  }

  function walk(matcher: TimeMatcher, start: number, end: number) {
    const times: number[] = [];
    for (let t = matcher.nextWakeupTime(start).getTime(); t < end; t = matcher.nextWakeupTime(t).getTime()) {
      times.push(t);
    }
    return times;
  }

  // Windows around DST transitions: gaps, repeated hours, a 30-minute shift and a shift at midnight
  const windows = [
    { timezone: 'America/New_York', start: '2025-03-09T04:00:00Z' },
    { timezone: 'America/New_York', start: '2025-11-02T04:00:00Z' },
    { timezone: 'Australia/Lord_Howe', start: '2025-04-05T12:00:00Z' },
    { timezone: 'America/Santiago', start: '2025-04-05T22:00:00Z' },
    { timezone: 'Asia/Kathmandu', start: '2024-02-28T12:00:00Z' },
  ];
  const patterns = ['*/10 * * * * *', '*/5 * * * *', '30 1 * * *', '30 2 * * *', '0 0 * * *', '0 0 L * *'];

  test.each(windows)('should find every match in $timezone from $start', ({ timezone, start }) => {
    const startMs = Date.parse(start);
    const endMs = startMs + 30 * HOUR;
    for (const pattern of patterns) {
      const matcher = new TimeMatcher(pattern, timezone);
      expect(walk(matcher, startMs, endMs)).toEqual(scan(matcher, startMs, endMs));
    }
  });

  it('should skip ahead to distant matches', () => {
    const matcher = new TimeMatcher('10 19 28-31 * *', 'America/New_York');
    expect(matcher.nextWakeupTime(new Date('2026-09-01T00:00:00Z')).toISOString()).toBe('2026-09-28T23:10:00.000Z');
    expect(new TimeMatcher('0 0 29 2 *', 'UTC').nextWakeupTime(new Date('2025-01-01T00:00:00Z')).toISOString()).toBe(
      '2028-02-29T00:00:00.000Z',
    );
  });

  it('should return whole seconds strictly after the base time', () => {
    const matcher = new TimeMatcher('* * * * * *', 'UTC');
    expect(matcher.nextWakeupTime(Date.parse('2025-01-01T00:00:00.500Z')).toISOString()).toBe(
      '2025-01-01T00:00:01.000Z',
    );
    expect(matcher.nextWakeupTime(Date.parse('2025-01-01T00:00:01Z')).toISOString()).toBe('2025-01-01T00:00:02.000Z');
  });
});
