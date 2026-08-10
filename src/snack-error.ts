import { MatSnackBar } from '@angular/material/snack-bar';
import { catchError, Observable, pipe, throwError, UnaryFunction } from 'rxjs';

export function snackError<T>(
  snackbar: MatSnackBar,
  message: string | ((error: any) => string),
  duration = 5000,
): UnaryFunction<Observable<T>, Observable<T>> {
  return pipe(
    catchError((error) => {
      console.error(message, error);
      snackbar.open(typeof message === 'string' ? message : message(error), 'Dismiss', {
        panelClass: 'error-theme',
        duration,
      });
      return throwError(() => error);
    }),
  );
}
