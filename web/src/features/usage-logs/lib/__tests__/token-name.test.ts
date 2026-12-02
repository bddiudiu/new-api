/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { createInstance } from 'i18next'
import { describe, expect, test } from 'vitest'

import en from '@/i18n/locales/en.json'
import zh from '@/i18n/locales/zh.json'

import { formatLogSource, logTokenName } from '../format'

describe('usage log token name', () => {
  test('translates the name the gateway wrote when the log has no token', async () => {
    const i18n = createInstance()
    await i18n.init({
      lng: 'zh',
      resources: { zh: { translation: { 'Model test': '模型测试' } } },
    })

    expect(
      logTokenName({ token_id: 0, token_name: 'Model test' }, i18n.t)
    ).toBe('模型测试')
  })

  test('keeps the name of a real token as written when it equals a translation key', async () => {
    const i18n = createInstance()
    await i18n.init({
      lng: 'zh',
      resources: { zh: { translation: { 'Model test': '模型测试' } } },
    })

    expect(
      logTokenName({ token_id: 7, token_name: 'Model test' }, i18n.t)
    ).toBe('Model test')
  })
})

describe('usage log source', () => {
  test('defaults unset tracked logs to Third-party App in the active locale and preserves custom sources', async () => {
    const enI18n = createInstance()
    await enI18n.init({
      lng: 'en',
      resources: {
        en: {
          translation: {
            'Third-party App': en.translation['Third-party App'],
            Playground: en.translation.Playground,
          },
        },
      },
    })
    const zhI18n = createInstance()
    await zhI18n.init({
      lng: 'zh',
      resources: {
        zh: {
          translation: {
            'Third-party App': zh.translation['Third-party App'],
            Playground: zh.translation.Playground,
          },
        },
      },
    })

    for (const trackedType of [2, 5, 6, 8, 10, 13]) {
      expect(formatLogSource({ type: trackedType, source: '' }, enI18n.t)).toBe(
        'Third-party App'
      )
      expect(formatLogSource({ type: trackedType, source: '' }, zhI18n.t)).toBe(
        '三方应用'
      )
    }
    expect(
      formatLogSource({ type: 2, source: 'playground' }, enI18n.t)
    ).toBe('Playground')
    expect(
      formatLogSource({ type: 2, source: 'playground' }, zhI18n.t)
    ).toBe('游乐场')
    expect(formatLogSource({ type: 2, source: 'zhan_ai' }, zhI18n.t)).toBe(
      'zhan_ai'
    )

    for (const ignoredType of [1, 3, 4, 7, 9, 11, 12]) {
      expect(formatLogSource({ type: ignoredType, source: '' }, enI18n.t)).toBe(
        ''
      )
    }
  })
})
