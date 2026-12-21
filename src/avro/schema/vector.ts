import type { VectorElement } from '../../metadata/index.js';

export function avroVectorElement(
  element: VectorElement,
): 'int' | 'long' | 'float' | 'double' {
  switch (element) {
    case 'int8':
    case 'int16':
    case 'int32': return 'int';
    case 'int64': return 'long';
    case 'float16':
    case 'float32': return 'float';
    case 'float64': return 'double';
  }
}
