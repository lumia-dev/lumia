#!/usr/bin/env python
import os
from loguru import logger
from transport.core import Model14C
from transport.emis import Emissions
from transport.observations_14c import Observations
from transport.files.lumia import LumiaFootprintFile
from transport.files.stilt import StiltFootprintFile
from transport.concentrations import read_conc_file
from pandas import Timedelta
from pathlib import Path


class MultiTracer(Model14C):
    _footprint_class = LumiaFootprintFile

    @property
    def footprint_class(self):
        return self._footprint_class


class Stilt(Model14C):
    _footprint_class = StiltFootprintFile

    @property
    def footprint_class(self):
        return self._footprint_class

def parse_key_value_paths(values, argname: str):
    """
    Parse CLI values of the form:
        flsk=/path/to/flask intg=/path/to/integrated hrly=/path/to/instant

    Backward compatibility:
        if a single value is provided without '=', return it as a plain string path.
    """
    if values is None:
        return None

    if isinstance(values, str):
        values = [values]

    if len(values) == 1 and "=" not in values[0]:
        return values[0]

    parsed = {}
    for item in values:
        if "=" not in item:
            raise ValueError(
                f"Invalid value for {argname}: {item!r}. "
                f"Expected key=path, e.g. flsk=/path/to/flask"
            )
        key, path = item.split("=", 1)
        key = key.strip()
        path = path.strip()

        if not key:
            raise ValueError(f"Invalid empty key in {argname}: {item!r}")
        if not path:
            raise ValueError(f"Invalid empty path in {argname}: {item!r}")

        parsed[key] = path

    return parsed

if __name__ == '__main__':
    import sys
    from argparse import ArgumentParser, REMAINDER

    p = ArgumentParser()
    p.add_argument('--setup', action='store_true', default=False, help="Setup the transport model (copy footprints to local directory, check the footprint files, ...)")
    p.add_argument('--forward', '-f', action='store_true', default=False, help="Do a forward run")
    p.add_argument('--adjoint', '-a', action='store_true', default=False, help="Do an adjoint run")
    p.add_argument(
        '--footprints', '-p',
        nargs='+',
        required=True,
        help=(
            "Footprint path(s). Either a single path, or repeated key=path values, e.g. "
            "--footprints flsk=/path/Flask intg=/path/Integrated hrly=/path/Instant"
        )
    )
    p.add_argument('--check-footprints', action='store_true', help='Determine which footprint file correspond to each observation')
    p.add_argument(
        '--copy-footprints',
        nargs='+',
        default=None,
        help=(
            "Optional local copy destination(s). Either a single path, or repeated key=path values, e.g. "
            "--copy-footprints flsk=/scratch/Flask intg=/scratch/Integrated hrly=/scratch/Instant"
        )
    )
    p.add_argument('--adjtest', '-t', action='store_true', default=False, help="Perform and adjoint test")
    p.add_argument('--serial', '-s', action='store_true', default=False, help="Run on a single CPU")
    p.add_argument('--tmp', default='/tmp', help='Path to a temporary directory where (big) files can be written')
    p.add_argument('--ncpus', '-n', default=os.cpu_count(), type=int)
    p.add_argument('--max-footprint-length', type=Timedelta, default='14D', help="Ignore the part of the footprints that is further back in time than this (default: 14D)")
    p.add_argument('--verbosity', '-v', default='INFO')
    p.add_argument('--background', '-b', type=str, nargs='*', default=None, help="Path or glob pattern pointing to concentrations files to use as background (files should be in the CAMS format). If a 'mix_background' field is present in the observations, the backgrounds won't be re-interpolated")
    p.add_argument('--obs', required=True)
    p.add_argument('--emis')#, required=True)
    p.add_argument('args', nargs=REMAINDER)
    
    args = p.parse_args(sys.argv[1:])

    # Parse footprint arguments
    try:
        args.footprints = parse_key_value_paths(args.footprints, '--footprints')
        args.copy_footprints = parse_key_value_paths(args.copy_footprints, '--copy-footprints')
    except ValueError as e:
        p.error(str(e))

    # Set the verbosity in the logger (loguru quirks ...)
    logger.remove()
    logger.add(sys.stderr, level=args.verbosity)
    logger.debug('test')

    obs = Observations.read(args.obs)

    # Set the max time limit for footprints:
    LumiaFootprintFile.maxlength = args.max_footprint_length
    logger.info(f'Footprints are limited to {args.max_footprint_length} (use --max-footprint-length to change this)')

    # Optional: detect footprints
    if args.check_footprints or 'footprint' not in obs.columns:
        obs.check_footprints(args.footprints, LumiaFootprintFile, local=args.copy_footprints)

    # Optional: interpolate a background field:
    if args.background:# and 'mix_background' not in obs.columns:
        logger.info(f'Interpolating backgrounds from {args.background}')
        logger.debug(args.background)
        bg = read_conc_file(args.background)
        obs.interp_background(bg, LumiaFootprintFile)
        if not args.forward or args.adjoint or args.adjtest:
            obs.write(args.obs)

    model = MultiTracer(parallel=not args.serial, ncpus=args.ncpus, tempdir=args.tmp)

    emis = Emissions.read(args.emis)

    if args.forward:
        obs = model.run_forward(obs, emis)
        obs.write(args.obs)

    elif args.adjoint :
        adj = model.run_adjoint(obs, emis)
        adj.write(args.emis)

    elif args.adjtest :
        model.adjoint_test(obs, emis)
