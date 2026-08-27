import { useState } from 'react';

interface LoginPanelProps {
  isAdmin: boolean;
  onLogin: (password: string) => Promise<void>;
  onLogout: () => void;
}

export function LoginPanel({ isAdmin, onLogin, onLogout }: LoginPanelProps) {
  const [open, setOpen] = useState(false);
  const [password, setPassword] = useState('');
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);

  const submit = async (event: React.FormEvent) => {
    event.preventDefault();
    setError('');
    setLoading(true);
    try {
      await onLogin(password);
      setPassword('');
      setOpen(false);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Login failed');
    } finally {
      setLoading(false);
    }
  };

  if (isAdmin) {
    return (
      <button
        type="button"
        onClick={onLogout}
        style={{ padding: '8px 12px', borderRadius: '6px', border: '1px solid #747b86', background: '#3b3f46', color: '#fff' }}
      >
        Logout admin
      </button>
    );
  }

  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        style={{ padding: '8px 12px', borderRadius: '6px', border: '1px solid #747b86', background: '#3b3f46', color: '#fff' }}
      >
        Admin
      </button>
      {open && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Admin login"
          onClick={() => setOpen(false)}
          style={{
            position: 'fixed',
            inset: 0,
            zIndex: 1000,
            display: 'grid',
            placeItems: 'center',
            padding: '24px',
            backgroundColor: 'rgba(15, 23, 42, 0.55)',
          }}
        >
          <form
            onSubmit={submit}
            onClick={(event) => event.stopPropagation()}
            style={{
              width: 'min(360px, 100%)',
              display: 'grid',
              gap: '14px',
              padding: '22px',
              borderRadius: '8px',
              backgroundColor: '#ffffff',
              color: '#24272b',
              boxShadow: '0 22px 60px rgba(0, 0, 0, 0.35)',
            }}
          >
            <div>
              <h3 style={{ margin: 0, fontSize: '18px' }}>Admin login</h3>
              <p style={{ margin: '6px 0 0 0', color: '#5a616b', fontSize: '13px' }}>
                Unlock camera controls, logs, and job resubmission.
              </p>
            </div>
            <input
              autoFocus
              type="password"
              value={password}
              onChange={(event) => setPassword(event.target.value)}
              placeholder="Password"
              style={{ padding: '10px 12px', borderRadius: '6px', border: '1px solid #b8c0cc' }}
            />
            {error && <span style={{ color: '#b91c1c', fontSize: '13px' }}>{error}</span>}
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: '8px' }}>
              <button
                type="button"
                onClick={() => setOpen(false)}
                style={{ padding: '8px 12px', borderRadius: '6px', border: '1px solid #cbd5e1', background: '#ffffff', color: '#24272b' }}
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={loading || password.length === 0}
                style={{ padding: '8px 12px', borderRadius: '6px', border: '1px solid #3b3f46', background: '#3b3f46', color: '#fff' }}
              >
                {loading ? 'Logging in...' : 'Login'}
              </button>
            </div>
          </form>
        </div>
      )}
    </>
  );
}