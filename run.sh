#!/usr/bin/env bash

mpicc -o main main.c -lm &&
	mpirun -np "$1" main
