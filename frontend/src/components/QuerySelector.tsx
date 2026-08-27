// frontend/src/components/QuerySelector.tsx

import styles from '../styles/QueryComponent.module.css';

export const queries = [
  { id: 'red-detect', label: 'Red Cars Detection', desc: 'Detects and reports all the frames in which a red car appears.' },
  { id: 'color-detect', label: 'Car Color Detection', desc: 'Detects the color of all the cars present in the frame.' },
  { id: 'num2-detect', label: 'Car Number 2 Detection', desc: 'Detects and reports all the frames in which a car with number 2 appears.' },
  { id: 'num-detect', label: 'Car Number Detection', desc: 'Detects the numbers on all cars in the scene.' },
  { id: 'multi-cars', label: 'Multiple Cars in Frame', desc: 'Detects the number of cars appearing in a single frame.' }
];

interface QuerySelectorProps {
  selectedQuery: string;
  onChange: (id: string) => void;
}

export function QuerySelector({ selectedQuery, onChange }: QuerySelectorProps) {
  return (
    <div className={styles.queriesContainer}>
      <h4 className={styles.title}>QUERIES</h4>
      <div className={styles.queryList}>
        {queries.map((q) => {
          const isActive = selectedQuery === q.id;
          return (
            <button
              key={q.id}
              type="button"
              onClick={() => onChange(q.id)}
              className={isActive ? styles.queryItemActive : styles.queryItem}
            >
              {q.label}
            </button>
          );
        })}
      </div>
    </div>
  );
}