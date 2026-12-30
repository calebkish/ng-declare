import '@angular/compiler';
import { getTestBed, TestBed } from '@angular/core/testing';
import { BrowserTestingModule, platformBrowserTesting } from '@angular/platform-browser/testing';
import { afterEach, beforeEach } from 'vitest';

// TestBed registers its own cleanup hooks only when the test functions are global.
beforeEach(() => {
  TestBed.resetTestingModule();
});
afterEach(() => {
  TestBed.resetTestingModule();
});

getTestBed().initTestEnvironment(BrowserTestingModule, platformBrowserTesting());
