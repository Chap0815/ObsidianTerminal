"""Project the locked distributions into a private Windows runtime."""

from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, build_opener


io_path = runpy.run_path(str(Path(__file__).resolve().parents[1] / "trading" / "file_paths.py"))["io_path"]
REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
VENDOR_TREE_SHA256 = "0b59dcad1f697a4a771b14ce529da00570a49634c15f6408461311c633ab0400"
VENDOR_SITE_README = "Lib/site-packages/README.txt"
VENDOR_SITE_README_BYTES = (
    b"This directory exists so that 3rd party packages can be installed\r\n"
    b"here.  Read the source for site.py for more details.\r\n"
)
# The runner and updater import bot_utils eagerly, including the CCXT cohort.
UPDATE_RUNNER_LOCK = """\
aiodns==4.0.4 --hash=sha256:c24dd605bac70a1676ce503f967a98483ff163507198557d8e9db16267e6cfd2
aiohappyeyeballs==2.7.1 --hash=sha256:9243213661e29250eb41368e5daa826fc017156c3b8a11440826b2e3ed376472
aiohttp==3.14.4 --hash=sha256:69dcb02d33dfe415d5ee342cc63b7d320efcaf4b761701c7bd7bfb91c715481a
aiosignal==1.4.0 --hash=sha256:053243f8b92b990551949e63930a839ff0cf0b0ebbe0597b0f3fb19e1a0fe82e
attrs==26.1.0 --hash=sha256:c647aa4a12dfbad9333ca4e71fe62ddc36f4e63b2d260a37a8b83d2f043ac309
ccxt==4.5.64 --hash=sha256:1d38985ccd309806262f8b92925fb59b2fe276ce97a8025ebb72c208acb92ba5
certifi==2026.10.19 --hash=sha256:42d35340cc5b9ba78e818ddbff0c5b1c2b779de448a340fd1b989f5fa8670e1b
cffi==2.0.0 --hash=sha256:da68248800ad6320861f129cd9c1bf96ca849a2771a59e0344e88681905916f5 --hash=sha256:19f705ada2530c1167abacb171925dd886168931e0a7b78f5bffcae5c6b5be75
charset-normalizer==3.4.7 --hash=sha256:5ed6ab538499c8644b8a3e18debabcd7ce684f3fa91cf867521a7a0279cab2d6 --hash=sha256:3946fa46a0cf3e4c8cb1cc52f56bb536310d34f25f01ca9b6c16afa767dab110
coincurve==21.0.0 --hash=sha256:5dd7b66b83b143f3ad3861a68fc0279167a0bae44fe3931547400b7a200e90b1 --hash=sha256:54d9500c56d5499375e579c3917472ffcf804c3584dd79052a79974280985c74
cryptography==50.0.2 --hash=sha256:4e81d95e5bafc2d6e34e4bed780e53e4d5b9a2f928573428aa4d35fbec1eb0de --hash=sha256:7afa5a6602a9f29af1f3a2965f831bae7c9d5d597b7cbb716d41ab3b7d89879c
frozenlist==1.8.0 --hash=sha256:34187385b08f866104f0c0617404c8eb08165ab1272e884abc89c112e9c00746 --hash=sha256:878be833caa6a3821caf85eb39c5ba92d28e85df26d57afb06b35b2efd937231
idna==3.18 --hash=sha256:7f952cbe720b688055e3f87de14f5c3e5fdaa8bc3928985c4077ca689de849a2
multidict==6.9.1 --hash=sha256:006c4478de0a1876f4834e14255776286f09b9846b505fe63f67f9d173a9487c --hash=sha256:024123f0ab402ab33828e24eb80fa8f25167d0d3783ba5f287e39ed741e6abf9 --hash=sha256:02f6d0c4b70f783305e73f9944d8efe6be1022550f0974ba0ae9d8893c0350fa --hash=sha256:02fe09dc197b8ae7e355371e51e5dce2f39060cd5a8badf94904527e23a3f188 --hash=sha256:03731f6fc036180700c9dc2308205a48e5ca6f3ff03087739ab746f294022201 --hash=sha256:03d47df72f084f757c1cb771188d5f4e3a805e4abc4d67e32509272343ae9382 --hash=sha256:03fac50ddfd8302175b77863a015eccfae76767cda5506eef86df559ba861e1f --hash=sha256:042fb0196047e786936a730bd302de83143950da45f2c16078da8f35e1cf7919 --hash=sha256:083735b7f395894e43adb278d5dae901448883a835ff8f1977e285fefdb10418 --hash=sha256:095d900c242e00fbe5f321ee072e7278b4153e78c5ce9c1efde167d62c1e4771 --hash=sha256:0a5769559e3312dd96731fbe15b4abb6033368ac1cad5a98dadd21946a4c7d6c --hash=sha256:0b2fb8c349d1103863750b5d8cb5ace766917f4b35f3d883c8f778853eaa9f76 --hash=sha256:0dd655518f136febd96c05131a76a863e32fc2a1d7acd4e3c959e3ceb77d8345 --hash=sha256:0f2ce963299d42fa3f22a90adc0fdf174792ffef5ff4c7ffb68260548fb05580 --hash=sha256:0f3bd290711c6e9486173a6ee7cd4e7f00c3971c7908c1ec1b6e5437c5e4c6f9 --hash=sha256:10083a8a0f4e1b26b599889e90b9802504ce5d3f7722f925bbb7ca47dd22a7c1 --hash=sha256:13849a1d4f54c3809ae721e9e83ab28f5ea602f33660cb84eb6ef261eac706c1 --hash=sha256:14c56f73e78faa1f68bbb826197cd5871994e70e841b8590829c35912ece5c64 --hash=sha256:15db6a102cbaf1949cf028ecf080aac76d20bcd29ad4e092574db6c6b7af78a5 --hash=sha256:19e31815d41cefc365489e591d105d2baceb2f65aa75d29471fbdbda8651e006 --hash=sha256:1a53de2772cfb74559df2eb4456ec4eeb908435ec55a84b69370d9d745d62aa8 --hash=sha256:1a8adfcaf96f587ab138476eaddef95f29b8a2a8a9afbfea8d2fd62180995d02 --hash=sha256:1a938761c77e0e6edb0c93d02f4e988d44a69e5195e5a3b893e5553311347132 --hash=sha256:1c9f3c25df6c9d3bbae4f6fd3f514b1c5c740a2110f56ccf36069c85417e289c --hash=sha256:1ca5ebe6d454f1e5496cf052386a559f1080bf2de75bf327ebca0a6003b79f19 --hash=sha256:1d804e4caf5d5da37d6dac1325da5629ebef1e27a294c2b568b295814aa36c7b --hash=sha256:1fee9a16d88a1c4865610de31ef5c666671020d7a81d1f510eaf3c97d00ebeba --hash=sha256:23136f5a564654eb61061ec6d5620a4c1ea32c8f552b65e9982a12b72bff601b --hash=sha256:2784090c30a586d5b45197bd9c32f87fb927216cde302f6cfd76d76577e90f08 --hash=sha256:29138fef49828542e859828107e42e50d0e587c513b7eb4b2d92bade2b0860fe --hash=sha256:2c1aeb92eea59d824f004341b26d5e4b47a8a441cf9726769b9a90abf9d0e08f --hash=sha256:2c5d675da8f1cb5650271c8ad5e95c0a3e5a183c105e72d953b12877b1c8d0fd --hash=sha256:3100d169ceb7bc8f05f89a6db11d1b21f119975fc26f29dc45a472e3569f0879 --hash=sha256:31199204b3ced121ff5407a2c342326a5d27e3870abbf94bd80dbd2451b7bc8f --hash=sha256:32217133dddc58c927805cf6c0731d8144584176b768042ee886d51e71860bc9 --hash=sha256:33fa55b990f81c2927e01399ace0d18926c69d69baa8cdaa819424132fb97987 --hash=sha256:35ba0263bae5dd3ad5aad767cc9afc01a8598c7dae30f1b3b2de98b1b32c28bd --hash=sha256:35fc236507fb1b3138f0af5ecd5f94ed752d4d6d826248eae425f86204013eea --hash=sha256:361f7206cf341ba94fb015688f5c8b480f8e63bd58a4c14a48aeca7851a241cc --hash=sha256:369b5aa01b241cd3fea6890bdbb11a1425d87bf1515831500d518f4223e9d72c --hash=sha256:37245ca4105386194dd1d292a6f2aae09bfe1bd7ac6f9ec25093e3cf8e9b143b --hash=sha256:372c063f37480f62c1ae32dc3a1a0a5942b180c883f99789075a8a8ec3c4e709 --hash=sha256:37a9ebe00c698279213d56e6c64e1962ab1e092918270649b397cac3dc196ca4 --hash=sha256:38c9986f9ce50c459b10de216a05f4bd7ed5ac63887d56e500a52bb464b861ce --hash=sha256:3adf06c66041aa21eeb8a71e82379b74773298c8e6d3d839b151aae441a99b94 --hash=sha256:3c95601ed98fad3f6e2f8fe809c3b526b0fab31ef525e00a155e227f3d17f58a --hash=sha256:40aec5299e1ed71fbb988389059da381c3c1a60e0c649acceb2a35d9b128848e --hash=sha256:43124fe172ada86d03ac3c8dc8179091341f6724d5e5d5b160e1587e4cd3761b --hash=sha256:4736d350371337825cac1793c9f7c40701c32a03912548c2a7608e51679cbb96 --hash=sha256:475d04d5192eba487a3e2f935976340baa24529046e9c1c9c7a3b7bf80445ae1 --hash=sha256:4a409ccc42aefec904038695d5d7fd6d8f3af2721b7b6401d55135ec7d6d298e --hash=sha256:4d718fa1b5f0d0dd75e86fbbc5b0c93ea3a5d65216c85c61cd5d7cdddfe08455 --hash=sha256:501ed8b02a5990c67a91c732843609d43a6be1f7576fcdfc867331239f37fbd3 --hash=sha256:539c2cd5fed0947c135cd7eabaaac55f48300dfa1de0f3ca4edb5efa6606f471 --hash=sha256:557a4e1708df428ebe6c3081c83a273d275dad2446ce0d81fc648ac71afdb18d --hash=sha256:56d834b74c993a7d7cb2b8ab33a0d55c3e0d4a3d2f2da2808a4ad3d79189711b --hash=sha256:5800368526647146978389dfaa46da3356291e9f0fff9a4ef12e8c2bef964a0d --hash=sha256:59c123d0e948d760a5f930f316cfefa07e8d632ab84327c0693ee6a88171154f --hash=sha256:5b30ddf7234e611ca877575b62840e6af5977f92f1f9d532eedbb05a44ff8004 --hash=sha256:5ecace251ccfa705bf3d7d35c5032cf750f5c629809740405697bce5c118c4a4 --hash=sha256:5f89dad732280e7a10b74d40b91364f88e13c3f2c08c2ef83a8cd42f7a61af2e --hash=sha256:637f4ae36264bd7b8d9a60193acddc1d735ad52e8ed53a19931ea6d921fea8e5 --hash=sha256:63ada7ee2e9345695f9e9bc4c65d72222253f07b1ac94fd0e37555cc6f3c7f60 --hash=sha256:6441cc837aea58be7d9baef1b2383eb8311ab9303f500f99ac90b584cd78bb14 --hash=sha256:658f90f49cf5af2441cad0a2b801c3ef520471989a1ec55bcb25b255b2ca8d2f --hash=sha256:66987aa68b0f7c2a1cc5f388ca962b8ed92b10f79de38d6d0d8c716154f519d9 --hash=sha256:696477ad71385c4795e3b8e4cf10b0d2c28c2a1ca6a955e031cb1e62993e9ee3 --hash=sha256:6b7e54fd883671d1a8810704851c044b7173287c552b9f5c3d9e0eb9f00ae194 --hash=sha256:6bc94fe17c3c56e5418f79515b786b101845f70609b0d19d0c1ba13448e5633a --hash=sha256:6e6b7e3a1520c39a2772f414cd9ddf5995f77e4e823dfa1522af383addd465a3 --hash=sha256:6ed30be8918e18c8bed0a2e8b70639ecf02feb61ed00ca2e41cfcb2a50fa3f42 --hash=sha256:73533644e1f69ea1164d56cc6505f564c6c44072b646b66d67df2d31fed0348c --hash=sha256:73bcafa21a78d0776b3ee7cd2a63c66f968eb7db8e8d594e32d7329950f6e828 --hash=sha256:7814bbee202acd3bd240204c17d8b87a4c48c81064fd8674dbe527d94d5a4290 --hash=sha256:783ba7d845d79ce976afd9c1e91a4e5714671defa198ee789e8b23316083a485 --hash=sha256:79da2491348b30810728050b4a8ec0416f85884125c2fd44655b3d01150d9c3e --hash=sha256:7a0c98f6a636adf0d7edd60c61589eaf52d149239af754d0bfeb0effedba53a8 --hash=sha256:7ab379f95caee071a37cbd8be86d4c65accc651d391f9f97748fef006f38769c --hash=sha256:7bf6478188f4e47bf5686e8a33da4ae28bf43b1b2528d9ee144d28492bfac60b --hash=sha256:7c6eecfab7ce4cd9487ff8ba936fe38cdfd68c04faf3d5c710363c6a8e695659 --hash=sha256:7c708566da8014b120a64b1eb6d200c6c0c8cb36296383723cdb6fc82038270b --hash=sha256:7c8d5882ba25ac0282258be435d8a05aa0cbcacfce15799154a338f847f159b9 --hash=sha256:7fc59e9ba821b220944ccfe0f89c9dc4745f6d097569992356eb03869f21e953 --hash=sha256:7fd79c521f6290c69125fa2b85fa65d9e657e6a8ffaf722dc881b926bef4aa5c --hash=sha256:803f8b575a71b1b299d677c28db0653459c79b5308874efec813f17b7457c7f1 --hash=sha256:8050e75af7e4c6e2d5260b84eeedb618f3e452e66473432e085b5d1b81429299 --hash=sha256:81cdc537e0a42e3c0170752fcadbe450246d5c3b4b7231d6eb9672456605ac94 --hash=sha256:827c92145b3b976b39430129c89d213b250dacbe5fce678e9a03940e6e848983 --hash=sha256:854fd2f1bc6e8a56b89910b5cd7261a8b40f13ebb31572da985ce59c7da0886d --hash=sha256:877ca17fdcfdf5c397493a71e5ff97a87bb181417fe717fdadc77c08c09301ac --hash=sha256:87cc632c88ee5dc80e12681047839304d98ee5c9a708d686505767001c9b8b9a --hash=sha256:8879510a76940670517ea1cb589978da44b86e286ec3e50d664ef330817afce7 --hash=sha256:8885e3808aedbd6725b921fb67dacaae0678933561ddd47c2b01315198c70e2e --hash=sha256:8b193bf7a443c97d81c47052f60c486071a4bdef4a573fa2514f920089414d45 --hash=sha256:8ed78ccad4c7b421804f5d524b7740946a7ef75d89dc0dac52e9d7c24c472410 --hash=sha256:8f2973bbd2bebd9d2e0cd6394c1292a1a19ccd56bdcbe1e174059f1a39be5b40 --hash=sha256:910d4260512660484c0dc1588a316fbb35a40c081c36fc51d1225351af17cfe4 --hash=sha256:95052e8777a86bae87c0bd0b5ab22d809e3d1d02bf69e3e66ddda5ba75a05805 --hash=sha256:95f273bea318a194f656527ee2ed19494327bc500b8e87d9358e3222579aa28d --hash=sha256:963a8d8f97057082679523d0fd4c53a38f86bc58cabe4556faef682ae53fa2fa --hash=sha256:976fd7689d69ec78d67d31d38d396d8adb562f7e8368279f76aed4aa451fa06d --hash=sha256:989261c5f1735a165f2e4e87cf6d5f17ab734fa18f9ad0383d5adfcdaefce701 --hash=sha256:9ae9614c317c50836689ce2dfde07c05fe0b16378562e2221746c3913ede3c80 --hash=sha256:9b0124b9c17e9890f0819b2e7a5f65ec9a2f5aabd6c8e7ad090c1675cf70dee6 --hash=sha256:9c4880d017555d70dea367dd49271830842d48e3891c2da97da7ce8c4abcee40 --hash=sha256:9c62e71e6289d78c0108d8aeb495f8bd3cad4bc1632fedddc9297ddf287ecc20 --hash=sha256:9d0a21cf76153de8f2d96a877991d6bc59b9ab5180b949e50db73cc193b4a694 --hash=sha256:9e14d17773b1b3c758ff153659a1824608a0cb562c45f484b5ed8a433428444a --hash=sha256:a16a1dc8529f9e734a41c3b856f3eae7ebacdc061dde3f8a844e0c7889c97203 --hash=sha256:a2212a0c842c723d919ea4a22a9296cb6b244b386e4e6ea92adfc7fbf3095519 --hash=sha256:a313bad717dde740959d50850c315b75fd4eb0c5e6b4dc8535db0f1c369be125 --hash=sha256:a32b78c1e52ebd8e247bb68300b90b233300d8816faa008ed0713bc539fb6af0 --hash=sha256:a3ffe881246d28a862f1985824f484cb7361f44d6b99c4c620436ef56462f38d --hash=sha256:a49ff5cdb33654cb7d6a3c377aa2a83ddefaa1db31eb10bcf3c180aa84f9af8a --hash=sha256:a8b75dd3d3638d9a19f23e84af4ffab3b8940422c0df2da2a77005ef5aa3d7ea --hash=sha256:ab64ace1a68682d191d9bedd9d4c939406ad86b1d9f628180410644249ad46c2 --hash=sha256:abc7c2e4b47bfe6a9aea434d3fdebb9597ee636e914e92ba352f2068b9142f4c --hash=sha256:ac348379cf4de5538a0a213be1532d289aa801ec5d267c5909446b9ea2f8e2c3 --hash=sha256:ac51cd64bae51c462ea58ad2492c9b8209667a4ef60c45c4a304518b67598d5d --hash=sha256:acddcac38adc8342ba48aba98896faa7928854bebb62542362138655b5367ee3 --hash=sha256:ad4528cdce058b684f75fad1faf4a6a6c992fe2f08376370ca66e4ce5916a84a --hash=sha256:aec65b53a07f580606593f877eefbb29a45939bfc0d3fe6e6d9f42b41b749f68 --hash=sha256:aef74e9beabbd6c4aafc091dabff86d046ccf013ce1e4396c0fbb01b4cad9de8 --hash=sha256:af1b5a92315048c3e36bbebfa7d4760a9c3e910bc4166f11b20d77d20d6bcfca --hash=sha256:b22ff30006a2f28f8bff878fb93413cbe3a4d1fd517c28081d848c90e9cfd2c8 --hash=sha256:b2483da477932ad1983d1d33c18bc3771c6fb00cfbaaed70a875fd547ef8e840 --hash=sha256:b2f0adc22a4eb31e545221d93fc73a0f6a8cc2379d0f4309f71d1d17ba938b82 --hash=sha256:b4c9e5d05b126b267ac048a89a0e2d9b48b1b648add62d4872906304a8590610 --hash=sha256:b4da208a63434d21a3df64d29758e650fc4aa8cb05848554b76949c296539cca --hash=sha256:b5f8771aaaed7f80e84a4e471d2f29ab6721e4595075e54d03ae1ed951b2000a --hash=sha256:b65121091567847a8cb520d364ab22ba90e00d3cc55fa9eb34bb439f0684bcd1 --hash=sha256:b66ccc5c2cdd26e74fa5d4c29ffae424cc6148bf93ce574821783fb3b6d452c5 --hash=sha256:b69651732c64afb691e50cdc3387cae305e0eeff8804fe3e3ce203876494932a --hash=sha256:b828cf64d62dc09ac183f03c1aeedd164ade96a2ce4934109452edf29de1dd13 --hash=sha256:b8a65621b98984a62e59403009591b8a5a7736273aefe1cab64cfb85b365cc07 --hash=sha256:bb0d664505f4b112f384cffeee82e91e3f6448d8e574989479db4439b68cba05 --hash=sha256:bb58ba73a3f96f9a3e46b1fab69929d7edbbddb3133ee74b5c3c54074a53c4f1 --hash=sha256:bc94a68ea5e18f8e85dc6b522bcb53093f692c8eb62b4837ac047da73956cbe4 --hash=sha256:bd82c4977196681a499bb6ca9e462afbc5c91c1c15b6a991dfbd72733fea4dd2 --hash=sha256:c0c88085affd35c33e124e36930c5ad96aff9294ce195eaa0fd9cec962b64a82 --hash=sha256:c148e8b596000dd3e4bfe206e70f3e666be18d72032e0012555f2373c52e35d6 --hash=sha256:c57541034d12b215ab0a2bfa371d1a8a198da18176d0426c27105b9161a6862d --hash=sha256:c9648ed33dc8179e4ec04bbc73bd7f0038e1e81217a69467f61f02a78bf07e88 --hash=sha256:ca65cced0d67a9039e93bcd98a369920e499bf98296844ff56ead01c9085321f --hash=sha256:cf22b43f35b7dbb9f71e8ee2041b5c00029cdfc28ede3a2f31cf8906f9a6c126 --hash=sha256:d35a4f1c63f07fbb8c8f9946dea98b21eddf6c57421585f71d91864be3ba2a24 --hash=sha256:d3b6e6840421c83ccb60398e333b44f910b0907bb409597685ab2eedd1e22eab --hash=sha256:d73fed4e37158ff00cd271871170b79e40138db51e625fd352fa17c6acb34f67 --hash=sha256:d7bf9e43282d69561618e8a0ea33368d532ebef42f15c096f427090521dd74f3 --hash=sha256:d9d6544790ba50438a9c1a903c3c4afb1ec8a7832db5518549275b40ef0dd4b1 --hash=sha256:db4d697b18b6ef5528b1f36bfa25072cd2a421869f5963bc0e92c8a34b9e2800 --hash=sha256:dd9a137a4a9becda3094f3831cd026380f75f6855e051eefe4c73ade524f1cc3 --hash=sha256:de7738b8c0bb74c4cc16bbd7fb49fc2bcf6430dba11b3432cd52768ae40933e8 --hash=sha256:e3b1aa25f01238886a6baed9e13b9a9240ed344346c79ae280ae65e8603b21d5 --hash=sha256:e58952f04772f59f11c6e007471449809a30165188669bca8fdb19dde40a8f24 --hash=sha256:e5ccad4b7bac125722f48d6f862bed3b514d8526deea06316bb72f152cd30a7c --hash=sha256:e7386aa18d98d6b8af44b92173654ec469237fda35f8e8523e43b581a86f476a --hash=sha256:e81ae656b9935ac4528a71f96bb7a14d949778ed1897c573d3e7ebb9187f8841 --hash=sha256:e8f1e362c9352b50ed120f001046fdbb80810c9d56580f4c3fc13bbe30823387 --hash=sha256:e96ca64383efa107262ee3949f047af5ee4f1845ba09463466c04d35a83bd3ec --hash=sha256:ea999ae6e80e66ad5eea287860951b033d0104ca34d6d87c7b5125ebe0e12721 --hash=sha256:ecc89dbd4155b2f8a47f4bbd89242a35ed15e8e0ec581cab5ac65fa38407329d --hash=sha256:ef01d29fca550ab871fd99154f82c6472aacf8e7def272dfb07b460123850390 --hash=sha256:f04551dce5a7db8c9659f2e4245494c182d0663b83661803e08d46bfcae5eda1 --hash=sha256:f0700527dd5bfa8b7204b08330542f4f388899d3c14d885d8a368992e0eb562d --hash=sha256:f2524ec55b3e65cbe235a8b3c36e2af3b635be02ed05e20c94e70c5c943c009e --hash=sha256:f5844e7befc707367807586f550fa97e23dcfef0728f02b98c7bc498a961a5df --hash=sha256:f9dad513626a33670f17cddc6078e30e311f444c957e8dbfc5b2b4603c8b4edb --hash=sha256:fc0dcb22fa9aeabfe3fa4e0430099acff985ec5d77a851382f76cc6146e780e5 --hash=sha256:fd882aa29bf402b62bf1fd7c19fd5df4b6528cf468a908864b39368572b662a9
packaging==26.2 --hash=sha256:5fc45236b9446107ff2415ce77c807cee2862cb6fac22b8a73826d0693b0980e
portalocker==3.2.0 --hash=sha256:3cdc5f565312224bc570c49337bd21428bba0ef363bbcf58b9ef4a9f11779968
propcache==0.5.2 --hash=sha256:d9ee8826a7d47863a08ac44e1a5f611a462eefc3a194b492da242128bec75b42 --hash=sha256:dfed59d0a5aeb01e242e66ff0300bc4a265a7c05f612d30016f0b60b1017d757
psutil==7.2.2 --hash=sha256:eb7e81434c8d223ec4a219b5fc1c47d0417b12be7ea866e24fb5ad6e84b3d988
pycares==5.0.1 --hash=sha256:bdc6bcafb72a97b3cdd529fc87210e59e67feb647a7e138110656023599b84da --hash=sha256:0e99af0a1ce015ab6cc6bd85ce158d95ed89fb3b654515f1d0989d1afcf11026
pycparser==3.0 --hash=sha256:b727414169a36b7d524c1c3e31839a521725078d7b2ff038656844266160a992
pywin32==312 --hash=sha256:b457f6d628a47e8a7346ce22acb7e1a46a4a78b52e1d17e1af56871bd19a93bc --hash=sha256:c53e878d15a1c44788082bfe712a905433473aa38f86375b7cf8b45e3acbaaf9
requests==2.34.2 --hash=sha256:2a0d60c172f83ac6ab31e4554906c0f3b3588d37b5cb939b1c061f4907e278e0
setuptools==84.1.0 --hash=sha256:5231689c6ac8156cd155cfb98c3fd6fb252c3e7e9bd3d78b64d3c55f132624c9
typing_extensions==4.16.0 --hash=sha256:481caa481374e813c1b176ada14e97f1f67a4539ce9cfeb3f350d78d6370c2e8
urllib3==2.8.0 --hash=sha256:0cf3cae568d36aa9576b28dfb35f11328f1cb974ca7647d9475ebb86c75ac6e3
yarl==1.25.1 --hash=sha256:7d575b54cb3863ef9bc290ea4b009999d55dc237326131e4853cf33e888fee03
"""
SYSTEM_ONLY_COMPONENTS = frozenset({
    "doc", "include", "lib/test",
    "dlls/_ctypes_test.pyd", "dlls/_testbuffer.pyd", "dlls/_testcapi.pyd",
    "dlls/_testclinic.pyd", "dlls/_testconsole.pyd", "dlls/_testimportmultiple.pyd",
    "dlls/_testinternalcapi.pyd", "dlls/_testmultiphase.pyd", "dlls/_testsinglephase.pyd",
    "libs/python3.lib", "libs/python312.lib",
})
PIN = re.compile(r"([A-Za-z0-9][A-Za-z0-9._-]*)==([A-Za-z0-9._+!-]+)((?: --hash=sha256:[0-9a-f]{64})+)")
PIP_ENTRY = """
import runpy, sys
sys.path.insert(0, sys.argv.pop(1))
if sys.argv[1]:
    sys.executable = sys.argv[1]
del sys.argv[1]
runpy.run_module('pip', run_name='__main__', alter_sys=True)
"""
VENV_ENTRY = """
import sys, venv
from pathlib import Path

class UpdateEnvironment(venv.EnvBuilder):
    def setup_scripts(self, context):
        context.env_dir = sys.argv[2]
        context.env_exe = str(Path(sys.argv[2]) / "Scripts" / "python.exe")
        super().setup_scripts(context)

base = Path(sys._base_executable).resolve(strict=True)
if sys.version_info[:3] != (3, 12, 10) or base.is_relative_to(Path(sys.argv[2]).resolve()):
    raise RuntimeError("A supported CPython base outside the previous environment is required")
UpdateEnvironment(with_pip=False).create(sys.argv[1])
"""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise ValueError("Unexpected dependency download redirect")


def digest(path: Path) -> bytes:
    with io_path(path, keep_short=True).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def read_lock(lock: Path) -> dict[str, tuple[str, set[str]]]:
    result = {}
    if lock.stat().st_size > 1024 * 1024:
        raise ValueError("Dependency lock exceeds the build size limit")
    for line in lock.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = PIN.fullmatch(line)
        if match is None:
            raise ValueError("Unpinned dependency in bundle lock")
        package, version, hashes = match.groups()
        name = normalize(package)
        if name in result:
            raise ValueError(f"Duplicate bundle dependency: {name}")
        result[name] = version, set(re.findall(r"[0-9a-f]{64}", hashes))
    return result


def download(url: str, host: str, output: Path, hashes: set[str]) -> None:
    origin = urlsplit(url)
    if origin.scheme != "https" or origin.netloc != host:
        raise ValueError("Unexpected dependency download origin")
    with build_opener(NoRedirect).open(url, timeout=30) as response:
        with output.open("xb") as stream:
            shutil.copyfileobj(response, stream)
    if digest(output).hex() not in hashes:
        raise ValueError(f"Dependency artifact differs from its lock: {output.name}")


def acquire(name: str, version: str, hashes: set[str], directory: Path,
            parse_wheel_filename, tag_ranks: dict) -> Path:
    metadata_url = f"https://pypi.org/pypi/{quote(name, safe='')}/{quote(version, safe='')}/json"
    with build_opener(NoRedirect).open(metadata_url, timeout=30) as response:
        metadata = json.load(response)
    artifacts = [item for item in metadata["urls"] if item["digests"]["sha256"] in hashes]
    compatible = []
    for item in artifacts:
        if item["filename"].endswith(".whl"):
            _, _, _, tags = parse_wheel_filename(item["filename"])
            ranks = [tag_ranks[tag] for tag in tags if tag in tag_ranks]
            if ranks:
                compatible.append((min(ranks), item))
    if compatible:
        best = min(rank for rank, _ in compatible)
        artifacts = [item for rank, item in compatible if rank == best]
    else:
        artifacts = [item for item in artifacts if item["filename"].endswith(".tar.gz")]
    if len(artifacts) != 1:
        raise ValueError(f"Bundle lock must identify one compatible pinned artifact for {name}")
    artifact = artifacts[0]
    filename = artifact["filename"]
    if not re.fullmatch(r"[A-Za-z0-9_.+!-]+", filename):
        raise ValueError(f"Invalid artifact filename for {name}")
    output = directory / filename
    download(artifact["url"], "files.pythonhosted.org", output, hashes)
    return output


def pip(wheel: Path, *arguments: str, executable: Path | None = None, env=None) -> None:
    environment = {key: value for key, value in (env if env is not None else os.environ).items()
                   if not key.startswith("PIP_")}
    environment.update(PIP_CONFIG_FILE=os.devnull, PIP_NO_INPUT="1")
    subprocess.run(
        [
            sys.executable, "-I", "-S", "-B", "-c", PIP_ENTRY, str(wheel),
            str(executable) if executable else "", "--isolated", "--disable-pip-version-check", "--no-cache-dir",
            *arguments,
        ],
        check=True,
        env=environment,
    )


def install_wheels(pip_wheel: Path, prefix: Path, wheels: list[Path], *, executable=None) -> None:
    pip(
        pip_wheel, "install", "--no-index", "--no-deps", "--no-compile", "--ignore-installed",
        "--prefix", str(prefix), *(str(wheel) for wheel in wheels), executable=executable,
    )


def build_sgmllib(pip_wheel: Path, source: Path, builder: Path, work: Path) -> Path:
    tools = work / "builder"
    install_wheels(pip_wheel, tools, [builder])
    projected_files(tools)
    wheel_directory = work / "built"
    wheel_directory.mkdir()
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("PIP_", "PYTHON"))}
    environment.update(PYTHONPATH=str(tools / "Lib" / "site-packages"), PYTHONNOUSERSITE="1",
                       PYTHONSAFEPATH="1", PYTHONDONTWRITEBYTECODE="1", PYTHONHASHSEED="0",
                       SOURCE_DATE_EPOCH="1700000000")
    # The initial isolated interpreter ignores PYTHONPATH. The PEP 517 child
    # inherits the separately verified setuptools projection.
    pip(pip_wheel, "wheel", "--no-index", "--no-deps", "--no-build-isolation",
        "--wheel-dir", str(wheel_directory), str(source), env=environment)
    wheels = list(wheel_directory.glob("sgmllib3k-1.0.0-*.whl"))
    if len(wheels) != 1:
        raise ValueError("Could not establish a single wheel from the pinned sgmllib3k source")
    return wheels[0]


def file_tree(root: Path, *, skip=None) -> dict[str, tuple[Path, bytes]]:
    result = {}
    directories = [root]
    while directories:
        directory = directories.pop()
        for native in io_path(directory, keep_short=True).iterdir():
            item = directory / native.name
            name = item.relative_to(root).as_posix()
            if skip is not None and skip(name.lower()):
                continue
            attributes = io_path(item, keep_short=True).lstat()
            if stat.S_ISLNK(attributes.st_mode) or getattr(attributes, "st_file_attributes", 0) & REPARSE_POINT:
                raise ValueError(f"Linked path in bundle projection: {item.name}")
            if stat.S_ISDIR(attributes.st_mode):
                directories.append(item)
            elif stat.S_ISREG(attributes.st_mode):
                key = name.lower()
                if key in result:
                    raise ValueError(f"Duplicate Windows path in bundle projection: {name}")
                result[key] = item, digest(item)
            else:
                raise ValueError(f"Invalid file type in bundle projection: {item.name}")
    return result


def projected_files(prefix: Path) -> dict[str, tuple[Path, bytes]]:
    physical = file_tree(prefix)
    site = prefix / "Lib" / "site-packages"
    seen = set()
    for record in sorted(site.glob("*.dist-info/RECORD")):
        with record.open(newline="", encoding="utf-8") as stream:
            for name, encoded, size in csv.reader(stream):
                installed = (site / name).resolve()
                if not installed.is_relative_to(prefix):
                    raise ValueError(f"Dependency RECORD leaves its install prefix: {name}")
                key = installed.relative_to(prefix).as_posix().lower()
                if key in seen or key not in physical:
                    raise ValueError(f"Duplicate or missing dependency RECORD file: {name}")
                seen.add(key)
                if installed == record and not encoded and not size:
                    continue
                file, sha = physical[key]
                expected = "sha256=" + base64.urlsafe_b64encode(sha).rstrip(b"=").decode("ascii")
                if encoded != expected or size != str(file.stat().st_size):
                    raise ValueError(f"Dependency RECORD hash or size mismatch: {name}")
    if seen != physical.keys() or not seen:
        raise ValueError("Dependency projection contains unrecorded files")
    return physical


def _verify_distribution_inventory(prefix: Path, expected: dict[str, str]) -> None:
    actual = {}
    site = prefix / "Lib" / "site-packages"
    for metadata in sorted(site.glob("*.dist-info/METADATA")):
        fields = BytesParser().parsebytes(metadata.read_bytes(), headersonly=True)
        names = fields.get_all("Name", [])
        versions = fields.get_all("Version", [])
        if len(names) != 1 or len(versions) != 1:
            raise ValueError("Invalid dependency inventory metadata")
        name = normalize(names[0])
        if name in actual:
            raise ValueError(f"Duplicate projected distribution: {name}")
        actual[name] = versions[0]
    if actual != expected:
        raise ValueError("Projected distribution inventory differs from the approved lock")


@contextmanager
def _locked_projection(lock: Path, pip_bootstrap_helper: Path, executable: Path):
    pins = read_lock(lock)
    if "pip" in pins or "setuptools" not in pins:
        raise ValueError("Bundle must supply its separate approved pip and locked setuptools")
    pip_pin = runpy.run_path(str(pip_bootstrap_helper))
    with tempfile.TemporaryDirectory(prefix="bundle-wheel-") as temporary:
        work = Path(temporary)
        downloads = work / "artifacts"
        downloads.mkdir()
        pip_wheel = downloads / pip_pin["_PIP_WHEEL_NAME"]
        download(pip_pin["_PIP_WHEEL_URL"], "files.pythonhosted.org",
                 pip_wheel, {pip_pin["_PIP_WHEEL_SHA256"]})
        sys.path.insert(0, str(pip_wheel))
        try:
            from pip._vendor.packaging.tags import sys_tags
            from pip._vendor.packaging.utils import parse_wheel_filename

            tag_ranks = {tag: rank for rank, tag in enumerate(sys_tags())}
        finally:
            sys.path.pop(0)
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = {name: pool.submit(acquire, name, version, hashes, downloads,
                                         parse_wheel_filename, tag_ranks)
                       for name, (version, hashes) in pins.items()}
            artifacts = {name: future.result() for name, future in futures.items()}
        if "sgmllib3k" in artifacts and artifacts["sgmllib3k"].name == "sgmllib3k-1.0.0.tar.gz":
            artifacts["sgmllib3k"] = build_sgmllib(pip_wheel, artifacts["sgmllib3k"],
                                                  artifacts["setuptools"], work)
        if any(wheel.suffix != ".whl" for wheel in artifacts.values()):
            raise ValueError("Unexpected source artifact in the installer wheel projection")

        reference = work / "reference"
        wheel_lock = work / "reference.lock"
        with wheel_lock.open("w", encoding="ascii") as stream:
            stream.write(f"pip=={pip_pin['_PIP_VERSION']} --hash=sha256:{pip_pin['_PIP_WHEEL_SHA256']}\n")
            for name, wheel in artifacts.items():
                version, hashes = pins[name]
                if wheel.parent != downloads:
                    hashes = {digest(wheel).hex()}
                row = " ".join(f"--hash=sha256:{value}" for value in sorted(hashes))
                stream.write(f"{name}=={version} {row}\n")
        locations = {downloads, *(wheel.parent for wheel in artifacts.values())}
        links = [part for directory in sorted(locations) for part in ("--find-links", str(directory))]
        pip(pip_wheel, "install", "--no-index", "--no-deps", "--no-compile", "--ignore-installed",
            "--only-binary=:all:", "--require-hashes", "--prefix", str(reference), *links,
            "-r", str(wheel_lock), executable=executable)
        dependencies = projected_files(reference)
        _verify_distribution_inventory(reference, {
            "pip": pip_pin["_PIP_VERSION"], **{name: version for name, (version, _) in pins.items()},
        })
        yield reference, dependencies


def _copy_files(source: Path, target: Path, files, approved) -> None:
    for key, (file, sha) in files.items():
        name = file.relative_to(source).as_posix()
        if key in approved:
            raise ValueError(f"Dependency would overwrite a pinned base file: {name}")
        destination = io_path(target / name, keep_short=True)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb") as output, file.open("rb") as opened:
            shutil.copyfileobj(opened, output)
        approved[key] = name, sha


def assemble(root: Path, lock: Path, manifest: Path, pip_bootstrap_helper: Path) -> None:
    vendor = Path(sys.executable).parent
    approved = {key: (file.relative_to(vendor).as_posix(), sha)
                for key, (file, sha) in file_tree(vendor).items()}
    with _locked_projection(lock, pip_bootstrap_helper, root / "python.exe") as (reference, dependencies):
        _copy_files(reference, root, dependencies, approved)
        with manifest.open("w", encoding="utf-8", newline="\n") as stream:
            for key in sorted(approved):
                name, sha = approved[key]
                stream.write(f"{sha.hex()}  {name}\n")


def _dependency_path(path: str) -> bool:
    return any(path == directory or path.startswith(directory + "/")
               for directory in ("lib/site-packages", "scripts", "share", "etc"))


def _volatile_path(path: str) -> bool:
    return path.endswith((".pyc", ".pyo")) or "__pycache__" in path.split("/")


def _system_optional_component(name: str) -> bool:
    return (name in SYSTEM_ONLY_COMPONENTS or
            name.startswith(("doc/", "include/", "lib/test/")))


def _verified_vendor_files(runtime: Path, *, system_base: bool = False):
    files = file_tree(runtime, skip=lambda name: _volatile_path(name) or (
        _dependency_path(name) and name not in {"lib/site-packages", VENDOR_SITE_README.lower()}
    ) or (
        _system_optional_component(name) if system_base else
        name == "include" or name.startswith("include/") or name in {"libs/python3.lib", "libs/python312.lib"}
    ))
    records = {key: (file.relative_to(runtime).as_posix(), sha) for key, (file, sha) in files.items()}
    if not system_base and VENDOR_SITE_README.lower() not in records:
        try:
            (runtime / VENDOR_SITE_README).lstat()
        except FileNotFoundError:
            records[VENDOR_SITE_README.lower()] = VENDOR_SITE_README, hashlib.sha256(VENDOR_SITE_README_BYTES).digest()
        else:
            raise ValueError("Installed Python base differs from the approved PSF runtime")
    content = "".join(f"{sha.hex()}  {name}\n" for _, (name, sha) in sorted(records.items()))
    if hashlib.sha256(content.encode("utf-8")).hexdigest() != VENDOR_TREE_SHA256:
        raise ValueError("Installed Python base differs from the approved PSF runtime")
    return files


def verified_system_base(executable: Path, prefix: Path) -> Path:
    prefix = prefix.absolute()
    executable = executable.absolute()
    if (executable.parent != prefix or executable.name.lower() not in {"python.exe", "pythonw.exe"}
            or prefix.resolve(strict=True) != prefix
            or any(getattr(part.lstat(), "st_file_attributes", 0) & REPARSE_POINT
                   for part in (prefix, *prefix.parents))):
        raise ValueError("Updater requires a regular, externally installed CPython base")
    _verified_vendor_files(prefix, system_base=True)
    return prefix / "python.exe"


def assemble_update(source: Path, target: Path, lock: Path, pip_bootstrap_helper: Path,
                    *, venv: bool = False) -> dict[str, str]:
    if target.exists() or target.is_symlink():
        raise ValueError("Runtime projection target already exists")
    approved = {}
    if venv:
        executable = source / "Scripts" / "python.exe"
        # Build with the external updater's base, never the environment being replaced.
        base_executable = Path(sys._base_executable).resolve(strict=True)
        subprocess.run([str(base_executable), "-I", "-S", "-B", "-c", VENV_ENTRY, str(target), str(source)],
                       check=True)
        approved.update((key, (path.relative_to(target).as_posix(), sha))
                        for key, (path, sha) in file_tree(target).items())
    else:
        # Pip writes this stable, installed path into Windows entry points.
        executable = source / "python.exe"
        base = _verified_vendor_files(source)
        target.mkdir()
        _copy_files(source, target, base, approved)
        if VENDOR_SITE_README.lower() not in approved:
            readme = target / VENDOR_SITE_README
            readme.parent.mkdir(parents=True, exist_ok=True)
            with readme.open("xb") as stream:
                stream.write(VENDOR_SITE_README_BYTES)
            approved[VENDOR_SITE_README.lower()] = VENDOR_SITE_README, hashlib.sha256(VENDOR_SITE_README_BYTES).digest()
    with _locked_projection(lock, pip_bootstrap_helper, executable) as (reference, dependencies):
        if not all(_dependency_path(key) for key in dependencies):
            raise ValueError("Locked wheel projects files outside the managed dependency locations")
        _copy_files(reference, target, dependencies, approved)
    actual = {key: (path.relative_to(target).as_posix(), sha)
              for key, (path, sha) in file_tree(target).items()}
    if actual != approved:
        raise ValueError("Runtime includes files outside the independently verified projection")
    return {name: sha.hex() for name, sha in approved.values()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--lock", required=True, type=Path)
    route = parser.add_mutually_exclusive_group(required=True)
    route.add_argument("--manifest", type=Path)
    route.add_argument("--update-from", type=Path)
    route.add_argument("--bootstrap-runner", action="store_true")
    parser.add_argument("--venv", action="store_true")
    parser.add_argument("--projection-proof", type=Path)
    parser.add_argument("--pip-bootstrap-helper", required=True, type=Path)
    args = parser.parse_args()
    try:
        if args.bootstrap_runner:
            if args.venv or args.projection_proof is None:
                parser.error("--bootstrap-runner requires --projection-proof")
            verified_system_base(Path(sys._base_executable), Path(sys.base_prefix))
            with args.lock.open("x", encoding="ascii") as lock:
                lock.write(UPDATE_RUNNER_LOCK)
            projection = assemble_update(args.root, args.root, args.lock, args.pip_bootstrap_helper, venv=True)
            with args.projection_proof.open("x", encoding="ascii") as proof:
                json.dump(projection, proof, sort_keys=True)
        elif args.update_from is None:
            if args.venv or args.projection_proof is not None:
                parser.error("--venv and --projection-proof require --update-from")
            assemble(args.root, args.lock, args.manifest, args.pip_bootstrap_helper)
        else:
            if args.projection_proof is None:
                parser.error("--update-from requires --projection-proof")
            projection = assemble_update(args.update_from, args.root, args.lock, args.pip_bootstrap_helper,
                                         venv=args.venv)
            with args.projection_proof.open("x", encoding="ascii") as proof:
                json.dump(projection, proof, sort_keys=True)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise SystemExit(f"Locked bundle rejected: {exc}") from exc


if __name__ == "__main__":
    main()
