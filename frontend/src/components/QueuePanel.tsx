import { useEffect, useState } from 'react';
import {
  DndContext,
  PointerSensor,
  closestCorners,
  useSensor,
  useSensors,
  type DragEndEvent,
} from '@dnd-kit/core';
import {
  SortableContext,
  arrayMove,
  useSortable,
  verticalListSortingStrategy,
} from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';
import { queries } from './QuerySelector';
import type { QueueItem, QueueState, SubmitError } from '../hooks/useQueryQueue';

interface QueuePanelProps {
  state: QueueState;
  submitPending?: boolean;
  submitError?: SubmitError | null;
  onSubmitManual?: (description: string) => void;
  onClearSubmitError?: () => void;
  isAdmin?: boolean;
  onMoveItem?: (itemId: string, newIndex: number) => void;
  onRemoveItem?: (itemId: string) => void;
  onClearQueue?: () => void;
}

interface SortableQueueItemProps {
  item: QueueItem;
  index: number;
  isAdmin: boolean;
  onRemoveItem?: (itemId: string) => void;
}

const queryLabel = (id: string, fallbackLabel?: string) => {
  const presetLabel = queries.find((query) => query.id === id)?.label;
  return presetLabel ?? fallbackLabel ?? id;
};

const formatEta = (seconds: number) => {
  if (seconds <= 0) {
    return 'starting now';
  }
  if (seconds < 60) {
    return `${seconds}s`;
  }
  const minutes = Math.floor(seconds / 60);
  const remaining = seconds % 60;
  return `${minutes}m ${remaining}s`;
};

function SortableQueueItem({
  item,
  index,
  isAdmin,
  onRemoveItem,
}: SortableQueueItemProps) {
  const { attributes, listeners, setNodeRef, transform, transition, isDragging } = useSortable({ id: item.id });

  return (
    <div
      ref={setNodeRef}
      style={{
        display: 'flex',
        justifyContent: 'space-between',
        gap: '12px',
        padding: '12px',
        borderRadius: '6px',
        backgroundColor: '#f4f6f8',
        transform: CSS.Transform.toString(transform),
        transition,
        opacity: isDragging ? 0.7 : 1,
      }}
    >
      <div style={{ display: 'flex', alignItems: 'center', gap: '8px', flex: 1, minWidth: 0 }}>
        {isAdmin && (
          <button
            type="button"
            aria-label={`Reorder ${queryLabel(item.query, item.label)}`}
            {...attributes}
            {...listeners}
            style={{
              border: '1px solid #cbd5e1',
              backgroundColor: '#ffffff',
              borderRadius: '6px',
              padding: '4px 6px',
              fontSize: '12px',
              cursor: 'grab',
              lineHeight: 1,
              flexShrink: 0,
            }}
          >
            ⋮⋮
          </button>
        )}
        <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {index + 1}. {queryLabel(item.query, item.label)}
        </span>
      </div>
      <div style={{ display: 'flex', alignItems: 'center', gap: '8px', flexWrap: 'wrap', justifyContent: 'flex-end' }}>
        <strong style={{ minWidth: '74px', textAlign: 'right' }}>{formatEta(item.etaSec)}</strong>
        {isAdmin && (
          <button
            type="button"
            onClick={() => onRemoveItem?.(item.id)}
            style={{
              border: '1px solid #fca5a5',
              backgroundColor: '#fff1f2',
              color: '#b91c1c',
              borderRadius: '6px',
              padding: '5px 9px',
              fontSize: '12px',
              cursor: 'pointer',
            }}
          >
            Remove
          </button>
        )}
      </div>
    </div>
  );
}

export function QueuePanel({
  state,
  submitPending = false,
  submitError = null,
  onSubmitManual,
  onClearSubmitError,
  isAdmin = false,
  onMoveItem,
  onRemoveItem,
  onClearQueue,
}: QueuePanelProps) {
  const [orderedUpcoming, setOrderedUpcoming] = useState(state.upcoming);
  const [manualDescription, setManualDescription] = useState('');
  const sensors = useSensors(
    useSensor(PointerSensor, {
      activationConstraint: {
        distance: 8,
      },
    }),
  );

  useEffect(() => {
    setOrderedUpcoming(state.upcoming);
  }, [state.upcoming]);

  const handleDragEnd = (event: DragEndEvent) => {
    const { active, over } = event;
    if (!over || active.id === over.id) {
      return;
    }

    const fromIndex = orderedUpcoming.findIndex((item) => item.id === active.id);
    const toIndex = orderedUpcoming.findIndex((item) => item.id === over.id);

    if (fromIndex < 0 || toIndex < 0) {
      return;
    }

    const reordered = arrayMove(orderedUpcoming, fromIndex, toIndex);
    setOrderedUpcoming(reordered);
    onMoveItem?.(active.id as string, toIndex);
  };

  const submitManual = (event: React.FormEvent) => {
    event.preventDefault();
    const description = manualDescription.trim();
    if (!description) {
      return;
    }
    onSubmitManual?.(description);
  };

  return (
    <section style={{
      backgroundColor: '#ffffff',
      border: '1px solid #d7dce2',
      borderRadius: '8px',
      padding: '18px',
      color: '#24272b',
      boxShadow: '0 8px 18px rgba(15, 23, 42, 0.08)',
    }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', gap: '16px', alignItems: 'baseline' }}>
        <div>
          <h4 style={{ margin: 0, fontSize: '14px', letterSpacing: '0.08em', color: '#5a616b' }}>QUERY QUEUE</h4>
          <p style={{ margin: '8px 0 0 0', fontSize: '18px', fontWeight: 700 }}>
            {queryLabel(state.active, state.activeLabel)}
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: '10px' }}>
          <span style={{ fontSize: '13px', color: '#5a616b' }}>
            {state.activeRemainingSec > 0 ? `next in ${formatEta(state.activeRemainingSec)}` : 'waiting'}
          </span>
          {isAdmin && state.upcoming.length > 0 && (
            <button
              type="button"
              onClick={() => {
                if (window.confirm('Clear all queued queries?')) {
                  onClearQueue?.();
                }
              }}
              style={{
                border: '1px solid #fca5a5',
                backgroundColor: '#fff1f2',
                color: '#b91c1c',
                borderRadius: '6px',
                padding: '6px 10px',
                fontSize: '12px',
                cursor: 'pointer',
              }}
            >
              Clear all
            </button>
          )}
        </div>
      </div>

      <form onSubmit={submitManual} style={{ marginTop: '14px', display: 'grid', gap: '8px' }}>
        <label htmlFor="manual-query-input" style={{ fontSize: '12px', fontWeight: 600, color: '#475569' }}>
          Add manual query description
        </label>
        <textarea
          id="manual-query-input"
          value={manualDescription}
          onChange={(event) => {
            setManualDescription(event.target.value);
            onClearSubmitError?.();
          }}
          placeholder="Example: Detects and reports all the frames in which a stolen green car appears."
          rows={3}
          style={{
            resize: 'vertical',
            borderRadius: '6px',
            border: '1px solid #cbd5e1',
            padding: '10px 12px',
            fontSize: '13px',
            lineHeight: 1.4,
          }}
        />
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '10px' }}>
          <span style={{ fontSize: '12px', color: '#64748b' }}>
            Manual query is prepared on backend before queue activation.
          </span>
          <button
            type="submit"
            disabled={submitPending || manualDescription.trim().length === 0}
            style={{
              border: '1px solid #2563eb',
              backgroundColor: submitPending ? '#bfdbfe' : '#2563eb',
              color: '#ffffff',
              borderRadius: '6px',
              padding: '7px 12px',
              fontSize: '12px',
              cursor: submitPending ? 'not-allowed' : 'pointer',
            }}
          >
            {submitPending ? 'Submitting...' : 'Submit manual query'}
          </button>
        </div>
        {submitError && (
          <div
            role="alert"
            style={{
              border: '1px solid #fecaca',
              backgroundColor: '#fff1f2',
              color: '#9f1239',
              borderRadius: '6px',
              padding: '8px 10px',
              fontSize: '12px',
            }}
          >
            {submitError.message}
          </div>
        )}
      </form>

      <div style={{ marginTop: '16px', display: 'grid', gap: '8px' }}>
        {orderedUpcoming.length === 0 ? (
          <div style={{ padding: '12px', borderRadius: '6px', backgroundColor: '#f4f6f8', color: '#5a616b' }}>
            No queued queries
          </div>
        ) : (
          <DndContext sensors={sensors} collisionDetection={closestCorners} onDragEnd={handleDragEnd}>
            <SortableContext items={orderedUpcoming.map((item) => item.id)} strategy={verticalListSortingStrategy}>
              {orderedUpcoming.map((item, index) => (
                <SortableQueueItem
                  key={item.id}
                  item={item}
                  index={index}
                  isAdmin={isAdmin}
                  onRemoveItem={onRemoveItem}
                />
              ))}
            </SortableContext>
          </DndContext>
        )}
      </div>
    </section>
  );
}