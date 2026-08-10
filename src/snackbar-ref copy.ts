import { MatSnackBar } from '@angular/material/snack-bar';

let instance: MatSnackBar | null = null;

/** Registers the app's MatSnackBar instance. Call once during bootstrap. */
export function registerSnackbar(snackbar: MatSnackBar): void {
  instance = snackbar;
}

/**
 * Returns the app's MatSnackBar instance without needing an injection context.
 * Throws if called before {@link registerSnackbar} has run at bootstrap.
 */
export function getSnackbar(): MatSnackBar {
  if (!instance) {
    throw new Error('Snackbar not registered — call registerSnackbar() at bootstrap.');
  }
  return instance;
}
