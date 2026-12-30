project('vnpy_sopt', 'cpp', version: '3.7.5.2.post1+pro', license: 'MIT',
        meson_version: '>=1.7.0', default_options: ['cpp_std=c++17', 'buildtype=release'])

if host_machine.system() != 'windows' or host_machine.cpu_family() != 'x86_64'
  error('SOPT 3.7.5_P2 requires Windows x64')
endif

target = meson.project_version().split('+')[1].to_upper()
api = 'vnpy_sopt/api'
libs = api / 'libs' / target
py = import('python').find_installation(pure: false)
fs = import('fs')
bind = run_command(py, '-c', 'import pybind11; print(pybind11.get_include())', check: true).stdout().strip()
add_project_arguments('-DSOPT_TARGET="' + target + '"', language: 'cpp')

foreach suffix, vendor : {'md': 'mduser', 'td': 'trader'}
  name = 'vnsopt' + suffix
  lib = libs / ('soptthost' + vendor + 'api_se')
  py.extension_module(name, api / 'vnsopt' / name / (name + '.cpp'),
    include_directories: include_directories(api / 'include', api / 'vnsopt', bind),
    link_args: [meson.current_source_dir() / (lib + '.lib')],
    install: true, subdir: api)
  install_data(lib + '.dll', install_dir: py.get_install_dir() / api)
  fs.copyfile(lib + '.dll')
endforeach

py.install_sources('vnpy_sopt/__init__.py', subdir: 'vnpy_sopt')
py.install_sources(api / '__init__.py', api / 'sopt_constant.py', subdir: api)
py.install_sources('vnpy_sopt/gateway/__init__.py', 'vnpy_sopt/gateway/sopt_gateway.py',
                   subdir: 'vnpy_sopt/gateway')
