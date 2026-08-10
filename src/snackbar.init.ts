import { inject } from '@angular/core';
import { MatSnackBar } from '@angular/material/snack-bar';
import { registerSnackbar } from '../_shared/util/snackbar-ref';

export const snackbarInitFn = () => {
  registerSnackbar(inject(MatSnackBar));
};
